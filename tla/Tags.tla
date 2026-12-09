---- MODULE Tags ----
\* Cache tags: the scripts and deleteTags() of lib/entries.ts.
\*
\* An entry is a hash field that expires at its deleteAt. A tag is a hash
\* with one field per entry written with the tag, named by the entry id. The
\* model has one entry id: entries only meet through the tag fields of their
\* own id.
\*
\* What is checked:
\*  - TagCoversEntry: a live entry is listed by every one of its tags, for at
\*    least as long as it lives. So a purge that starts later finds it.
\*  - PurgeComplete: when a purge ends, an entry that had all the purged tags
\*    when the purge started is gone, unless it was written again meanwhile.
\*
\* On a standalone server one script writes the tag fields and the entry. On
\* a Cluster the tags are in other slots: one script call per tag, in any
\* order, and then the entry. A writer can fail between the calls.
\*
\* Time is a counter. A field whose expiration is not after `now` is gone.
EXTENDS Naturals, FiniteSets

CONSTANTS
  Tags,             \* the cache tags
  Writers,          \* processes that write the entry
  MaxTime,          \* the clock runs from 0 to MaxTime
  Cluster,          \* TRUE: tags and entry are written by separate calls
  AllKeysEviction,  \* TRUE: the server may evict a tag key (allkeys-* policy)
  Bug               \* "none", or the name of a mistake the model must catch

VARIABLES
  now,
  entry,      \* [tags, deleteAt], deleteAt 0 when there is no entry
  tagExp,     \* for each tag, when its field for the entry expires, 0 if none
  writer,     \* per writer: [pc, tags, deleteAt, todo]
  purge,      \* [pc, tags, toRead, found]
  target,     \* the purge in progress must delete the entry
  rewritten,  \* the entry was written again since the purge started
  purgeOk     \* no purge left behind an entry it had to delete

vars == <<now, entry, tagExp, writer, purge, target, rewritten, purgeOk>>

Max(a, b) == IF a > b THEN a ELSE b

NoEntry == [tags |-> {}, deleteAt |-> 0]
Idle == [pc |-> "idle", tags |-> {}, deleteAt |-> 0, todo |-> {}]
NoPurge == [pc |-> "idle", tags |-> {}, toRead |-> {}, found |-> FALSE]

Live == entry.deleteAt > now
Listed(t) == tagExp[t] > now

\* The tagEntry part of the scripts: add the field (HSETEX FNX PXAT), or keep
\* it for longer (HPEXPIREAT GT). A time in the past stores nothing.
TagExpAfter(t, deleteAt) ==
  LET current == IF Listed(t) THEN tagExp[t] ELSE 0
      wanted == IF deleteAt > now THEN deleteAt ELSE 0
  IN IF Bug = "tagExpiryShrinks" THEN wanted ELSE Max(current, wanted)

\* The HSETEX of the entry. A time in the past removes the field.
EntryAfter(tags, deleteAt) ==
  IF deleteAt > now THEN [tags |-> tags, deleteAt |-> deleteAt] ELSE NoEntry

Init ==
  /\ now = 0
  /\ entry = NoEntry
  /\ tagExp = [t \in Tags |-> 0]
  /\ writer = [w \in Writers |-> Idle]
  /\ purge = NoPurge
  /\ target = FALSE
  /\ rewritten = FALSE
  /\ purgeOk = TRUE

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ UNCHANGED <<entry, tagExp, writer, purge, target, rewritten, purgeOk>>

\* ucvSetEntry on a standalone server: the tags and the entry in one script
WriteAtOnce(w, tags, deleteAt) ==
  /\ ~Cluster
  /\ writer[w].pc = "idle"
  /\ tagExp' = [t \in Tags |-> IF t \in tags THEN TagExpAfter(t, deleteAt) ELSE tagExp[t]]
  /\ entry' = EntryAfter(tags, deleteAt)
  /\ rewritten' = TRUE
  /\ UNCHANGED <<now, writer, purge, target, purgeOk>>

\* writeEntry() on a Cluster starts
WriteStart(w, tags, deleteAt) ==
  /\ Cluster
  /\ writer[w].pc = "idle"
  /\ writer' = [writer EXCEPT ![w] = [pc |-> "writing", tags |-> tags, deleteAt |-> deleteAt, todo |-> tags]]
  /\ UNCHANGED <<now, entry, tagExp, purge, target, rewritten, purgeOk>>

\* One ucvTagEntry call
WriteTag(w, t) ==
  /\ writer[w].pc = "writing"
  /\ t \in writer[w].todo
  /\ Bug /= "entryBeforeTags"
  /\ tagExp' = [tagExp EXCEPT ![t] = TagExpAfter(t, writer[w].deleteAt)]
  /\ writer' = [writer EXCEPT ![w].todo = @ \ {t}]
  /\ UNCHANGED <<now, entry, purge, target, rewritten, purgeOk>>

\* The ucvSetEntry call, once every tag lists the entry
WriteEntry(w) ==
  /\ writer[w].pc = "writing"
  /\ writer[w].todo = {} \/ Bug = "entryBeforeTags"
  /\ entry' = EntryAfter(writer[w].tags, writer[w].deleteAt)
  /\ writer' = [writer EXCEPT ![w] = Idle]
  /\ rewritten' = TRUE
  /\ UNCHANGED <<now, tagExp, purge, target, purgeOk>>

\* A call failed, or the process died: the rest of the write never happens
WriteFails(w) ==
  /\ writer[w].pc = "writing"
  /\ writer' = [writer EXCEPT ![w] = Idle]
  /\ UNCHANGED <<now, entry, tagExp, purge, target, rewritten, purgeOk>>

\* deleteTags() starts: it will read the fields of every tag (HKEYS)
PurgeStart(tags) ==
  /\ purge.pc = "idle"
  /\ tags /= {}
  /\ purge' = [pc |-> "reading", tags |-> tags, toRead |-> tags, found |-> TRUE]
  /\ target' = (Live /\ tags \subseteq entry.tags)
  /\ rewritten' = FALSE
  /\ UNCHANGED <<now, entry, tagExp, writer, purgeOk>>

PurgeRead(t) ==
  /\ purge.pc = "reading"
  /\ t \in purge.toRead
  /\ purge' = [purge EXCEPT !.toRead = @ \ {t}, !.found = @ /\ Listed(t)]
  /\ UNCHANGED <<now, entry, tagExp, writer, target, rewritten, purgeOk>>

\* The entry is deleted (HDEL) when every purged tag listed it
PurgeDelete ==
  /\ purge.pc = "reading"
  /\ purge.toRead = {}
  /\ entry' = (IF purge.found THEN NoEntry ELSE entry)
  /\ tagExp' = [t \in Tags |->
       IF Bug = "purgeRemovesTagFields" /\ purge.found /\ t \in purge.tags THEN 0 ELSE tagExp[t]]
  /\ purgeOk' = (purgeOk /\ ((target /\ ~rewritten /\ ~purge.found) => ~Live))
  /\ purge' = NoPurge
  /\ target' = FALSE
  /\ UNCHANGED <<now, writer, rewritten>>

\* The key of the entry has an expiration, so every eviction policy can evict it
EvictEntry ==
  /\ Live
  /\ entry' = NoEntry
  /\ UNCHANGED <<now, tagExp, writer, purge, target, rewritten, purgeOk>>

\* A tag key has no expiration: only the allkeys-* policies can evict it
EvictTag(t) ==
  /\ AllKeysEviction
  /\ Listed(t)
  /\ tagExp' = [tagExp EXCEPT ![t] = 0]
  /\ UNCHANGED <<now, entry, writer, purge, target, rewritten, purgeOk>>

Next ==
  \/ Tick
  \/ \E w \in Writers, tags \in SUBSET Tags, deleteAt \in 1..MaxTime :
       WriteAtOnce(w, tags, deleteAt) \/ WriteStart(w, tags, deleteAt)
  \/ \E w \in Writers, t \in Tags : WriteTag(w, t)
  \/ \E w \in Writers : WriteEntry(w) \/ WriteFails(w)
  \/ \E tags \in SUBSET Tags : PurgeStart(tags)
  \/ \E t \in Tags : PurgeRead(t) \/ EvictTag(t)
  \/ PurgeDelete
  \/ EvictEntry

Spec == Init /\ [][Next]_vars

TagCoversEntry == Live => \A t \in entry.tags : tagExp[t] >= entry.deleteAt

PurgeComplete == purgeOk
====
