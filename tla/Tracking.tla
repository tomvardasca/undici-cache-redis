---- MODULE Tracking ----
\* Client-side tracking: get(), the writes, #subscribe() and close() of
\* lib/valkey-cache-store.ts, for one store and one URL.
\*
\* The store keeps what it read in memory. The server remembers that the
\* store's connection read the key and, when the key changes, sends one
\* invalidation to a second connection of the store (the subscriber).
\* Replies and invalidations travel on different connections, so they arrive
\* in any order. Either connection can die at any time, and the store only
\* notices later.
\*
\* Other stores are the environment: they only reach this store by changing
\* the key on the server (OtherWrite, Flush).
\*
\* What is checked:
\*  - Coherent: what the store has in memory is what the server has, except
\*    while an invalidation is on its way or while a connection is dead and
\*    the store has not noticed yet.
\*  - ReadYourWrites: the store never has in memory something older than a
\*    write of its own that the server acknowledged.
\*  - CacheOnlyWhenReady, ReadyMeansTracking: memory is only used while the
\*    server tracks this connection and redirects to the live subscriber.
\*  - NothingAfterQuit: once close() sent QUIT, nothing else is sent.
\*  - Recovers (liveness): when the connections stop dying, tracking comes
\*    back.
\*
\* The content of the key is a version number: every write makes a new one.
\* A lookup in flight forgets its result when its group is invalidated: this
\* is the `valid` flag here, and Versions.tla checks the counter behind it.
EXTENDS Naturals, Integers, Sequences

CONSTANTS
  MaxWrites,  \* versions the key can go through
  MaxKills,   \* how many times a connection dies
  MaxCmds,    \* lookups, writes and QUIT of the store in flight at once
  Bug         \* "none", or the name of a mistake the model must catch

VARIABLES
  \* The server
  value,        \* the version of the key
  srvTracking,  \* 0, or the subscriber id the store's connection redirects to
  srvTracked,   \* the server will invalidate the key for the store's connection
  \* The connections: "up", "dead" (the store has not noticed), "closed"
  main,
  sub,
  subId,        \* the id of the current subscriber connection
  cmds,         \* commands on the main connection, oldest first.
                \* reply is -1 until the server ran the command.
  pendingInv,   \* invalidations on their way to the subscriber
  kills,
  \* The store
  ready,         \* #trackingReady
  cache,         \* the version in memory, -1 for none
  subscriberId,  \* the id the store believes its subscriber has, 0 for none
  handshake,     \* CLIENT ID and SUBSCRIBE are in flight on the subscriber
  staleHandshake,  \* only with the bug "resendsSubscribe": the id of a dead
                   \* subscriber whose SUBSCRIBE is sent again on the next one
  acked,         \* the newest own write the server acknowledged
  closed         \* close() was called

vars == <<value, srvTracking, srvTracked, main, sub, subId, cmds, pendingInv, kills,
          ready, cache, subscriberId, handshake, staleHandshake, acked, closed>>

Max(a, b) == IF a > b THEN a ELSE b

Cmd(op, id, valid) == [op |-> op, id |-> id, valid |-> valid, reply |-> -1]

\* deleteGroup() and clear(): lookups in flight will not remember their result
Forget(q) == [i \in 1..Len(q) |-> IF q[i].op = "get" THEN [q[i] EXCEPT !.valid = FALSE] ELSE q[i]]

\* disable(): also, a tracking setup in flight no longer counts
Cancel(q) == [i \in 1..Len(q) |-> IF q[i].op \in {"get", "track"} THEN [q[i] EXCEPT !.valid = FALSE] ELSE q[i]]

\* The connection is new: what was not answered is sent again
Resend(q) == [i \in 1..Len(q) |-> [q[i] EXCEPT !.reply = -1]]

HasQuit == \E i \in 1..Len(cmds) : cmds[i].op = "quit"
CanSend == Len(cmds) < MaxCmds /\ ~HasQuit

\* The subscriber the server redirects to is connected
TargetAlive == srvTracking /= 0 /\ sub = "up" /\ subId = srvTracking

Init ==
  /\ value = 0
  /\ srvTracking = 0
  /\ srvTracked = FALSE
  /\ main = "up"
  /\ sub = "up"
  /\ subId = 1
  /\ cmds = <<>>
  /\ pendingInv = 0
  /\ kills = 0
  /\ ready = FALSE
  /\ cache = -1
  /\ subscriberId = 0
  /\ handshake = TRUE
  /\ staleHandshake = 0
  /\ acked = 0
  /\ closed = FALSE

\* get() that memory can't answer: a lookup is sent. It may remember its
\* result only if tracking is ready now.
GetSend ==
  /\ ~closed
  /\ ~(ready /\ cache /= -1)
  /\ CanSend
  /\ cmds' = Append(cmds, Cmd("get", 0, ready))
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, sub, subId, pendingInv, kills,
                 ready, cache, subscriberId, handshake, staleHandshake, acked, closed>>

\* A write or a delete: the store forgets the URL, then sends the command
SetSend ==
  /\ ~closed
  /\ CanSend
  /\ value < MaxWrites
  /\ cache' = (IF Bug = "keepsOwnWrite" THEN cache ELSE -1)
  /\ cmds' = Append(IF Bug = "keepsOwnWrite" THEN cmds ELSE Forget(cmds), Cmd("set", 0, FALSE))
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, sub, subId, pendingInv, kills,
                 ready, subscriberId, handshake, staleHandshake, acked, closed>>

\* The server runs the oldest command it has not run yet
ServerRuns ==
  /\ main = "up"
  /\ \E i \in 1..Len(cmds) :
       /\ cmds[i].reply = -1
       /\ \A j \in 1..(i - 1) : cmds[j].reply /= -1
       /\ cmds[i].op /= "quit"
       /\ LET c == cmds[i]
              written == IF value < MaxWrites THEN value + 1 ELSE value
              trackOk == sub = "up" /\ subId = c.id
          IN
          /\ value' = (IF c.op = "set" THEN written ELSE value)
          /\ srvTracked' = (IF c.op = "set" THEN FALSE
                            ELSE IF c.op = "get" THEN (srvTracked \/ srvTracking /= 0)
                            ELSE srvTracked)
          /\ pendingInv' = (IF c.op = "set" /\ srvTracked /\ TargetAlive THEN pendingInv + 1 ELSE pendingInv)
          /\ srvTracking' = (IF c.op = "track" /\ trackOk THEN c.id ELSE srvTracking)
          /\ cmds' = [cmds EXCEPT ![i].reply =
               IF c.op = "get" THEN value
               ELSE IF c.op = "set" THEN written
               ELSE IF trackOk THEN 1 ELSE 0]
  /\ UNCHANGED <<main, sub, subId, kills, ready, cache, subscriberId, handshake, staleHandshake, acked, closed>>

\* Another store changes the key
OtherWrite ==
  /\ value < MaxWrites
  /\ value' = value + 1
  /\ srvTracked' = FALSE
  /\ pendingInv' = (IF srvTracked /\ TargetAlive THEN pendingInv + 1 ELSE pendingInv)
  /\ UNCHANGED <<srvTracking, main, sub, subId, cmds, kills,
                 ready, cache, subscriberId, handshake, staleHandshake, acked, closed>>

\* FLUSHALL: every tracking connection is told, whatever it read
Flush ==
  /\ value < MaxWrites
  /\ value' = value + 1
  /\ srvTracked' = FALSE
  /\ pendingInv' = (IF TargetAlive THEN pendingInv + 1 ELSE pendingInv)
  /\ UNCHANGED <<srvTracking, main, sub, subId, cmds, kills,
                 ready, cache, subscriberId, handshake, staleHandshake, acked, closed>>

\* The store reads the reply of its oldest command
Reply ==
  /\ main /= "closed"
  /\ Len(cmds) > 0
  /\ cmds[1].reply /= -1
  /\ LET c == cmds[1] IN
     /\ cache' = (IF c.op = "get" /\ c.valid THEN c.reply ELSE cache)
     /\ acked' = (IF c.op = "set" THEN Max(acked, c.reply) ELSE acked)
     /\ ready' = (IF c.op = "track" /\ c.reply = 1
                  THEN (IF Bug = "trustsCancelledSetup" THEN TRUE ELSE c.valid /\ ~closed)
                  ELSE ready)
  /\ cmds' = Tail(cmds)
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, sub, subId, pendingInv, kills,
                 subscriberId, handshake, staleHandshake, closed>>

\* An invalidation arrives
Invalidated ==
  /\ pendingInv > 0
  /\ sub = "up"
  /\ pendingInv' = pendingInv - 1
  /\ cache' = -1
  /\ cmds' = (IF Bug = "remembersStaleLookup" THEN cmds ELSE Forget(cmds))
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, sub, subId, kills,
                 ready, subscriberId, handshake, staleHandshake, acked, closed>>

\* The main connection dies. The server forgets what it tracked for it.
MainDies ==
  /\ main = "up"
  /\ kills < MaxKills
  /\ kills' = kills + 1
  /\ main' = "dead"
  /\ srvTracking' = 0
  /\ srvTracked' = FALSE
  /\ UNCHANGED <<value, sub, subId, cmds, pendingInv,
                 ready, cache, subscriberId, handshake, staleHandshake, acked, closed>>

\* The store notices ('close'): disable(). Unanswered commands wait.
MainCloses ==
  /\ main = "dead"
  /\ main' = "closed"
  /\ ready' = (IF Bug = "keepsCacheOnMainClose" THEN ready ELSE FALSE)
  /\ cache' = (IF Bug \in {"keepsCacheOnMainClose", "disableKeepsMemory"} THEN cache ELSE -1)
  /\ cmds' = Resend(IF Bug = "keepsCacheOnMainClose" THEN cmds ELSE Cancel(cmds))
  /\ UNCHANGED <<value, srvTracking, srvTracked, sub, subId, pendingInv, kills,
                 subscriberId, handshake, staleHandshake, acked, closed>>

\* The main connection is back ('ready'): the commands that waited are sent,
\* then the redirect is set up again if the subscriber is known
MainConnects ==
  /\ main = "closed"
  /\ main' = "up"
  /\ cmds' = (IF subscriberId /= 0 /\ (~closed \/ Bug = "sendsAfterQuit") /\ Bug /= "forgetsRedirectOnReconnect"
              THEN Append(cmds, Cmd("track", subscriberId, TRUE)) ELSE cmds)
  /\ UNCHANGED <<value, srvTracking, srvTracked, sub, subId, pendingInv, kills,
                 ready, cache, subscriberId, handshake, staleHandshake, acked, closed>>

\* The subscriber connection dies. Invalidations on their way are lost.
SubDies ==
  /\ sub = "up"
  /\ kills < MaxKills
  /\ kills' = kills + 1
  /\ sub' = "dead"
  /\ pendingInv' = 0
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, subId, cmds,
                 ready, cache, subscriberId, handshake, staleHandshake, acked, closed>>

\* The store notices ('close'): the id is gone, and disable()
SubCloses ==
  /\ sub = "dead"
  /\ sub' = "closed"
  /\ subscriberId' = 0
  /\ handshake' = FALSE
  /\ staleHandshake' = (IF Bug = "resendsSubscribe" /\ handshake THEN subId ELSE staleHandshake)
  /\ ready' = (IF Bug = "keepsCacheOnSubClose" THEN ready ELSE FALSE)
  /\ cache' = (IF Bug \in {"keepsCacheOnSubClose", "disableKeepsMemory"} THEN cache ELSE -1)
  /\ cmds' = (IF Bug = "keepsCacheOnSubClose" THEN cmds ELSE Cancel(cmds))
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, subId, pendingInv, kills, acked, closed>>

\* The subscriber is back ('ready') with a new id, and asks for it
SubConnects ==
  /\ sub = "closed"
  /\ sub' = "up"
  /\ subId' = subId + 1
  /\ handshake' = ~closed
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, cmds, pendingInv, kills,
                 ready, cache, subscriberId, staleHandshake, acked, closed>>

\* CLIENT ID and SUBSCRIBE are answered: the store knows the id and asks the
\* server to redirect to it. After close() nothing more is sent.
Subscribed ==
  /\ handshake
  /\ sub /= "closed"
  /\ handshake' = FALSE
  /\ IF closed /\ Bug /= "sendsAfterQuit"
     THEN UNCHANGED <<subscriberId, cmds>>
     ELSE /\ subscriberId' = subId
          /\ cmds' = Append(cmds, Cmd("track", subId, TRUE))
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, sub, subId, pendingInv, kills,
                 ready, cache, staleHandshake, acked, closed>>

\* Only with the bug "resendsSubscribe": the client library sends the
\* SUBSCRIBE that the dead subscriber did not answer on the new one, and the
\* store takes the id it had asked the dead one for
StaleSubscribed ==
  /\ staleHandshake /= 0
  /\ sub = "up"
  /\ ~closed
  /\ staleHandshake' = 0
  /\ subscriberId' = staleHandshake
  /\ cmds' = Append(cmds, Cmd("track", staleHandshake, TRUE))
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, sub, subId, pendingInv, kills,
                 ready, cache, handshake, acked, closed>>

\* close(): QUIT is the last command
Close ==
  /\ ~closed
  /\ Len(cmds) < MaxCmds
  /\ closed' = TRUE
  /\ cmds' = Append(cmds, Cmd("quit", 0, FALSE))
  /\ UNCHANGED <<value, srvTracking, srvTracked, main, sub, subId, pendingInv, kills,
                 ready, cache, subscriberId, handshake, staleHandshake, acked>>

Next ==
  \/ GetSend \/ SetSend \/ ServerRuns \/ OtherWrite \/ Flush \/ Reply \/ Invalidated
  \/ MainDies \/ MainCloses \/ MainConnects
  \/ SubDies \/ SubCloses \/ SubConnects \/ Subscribed \/ StaleSubscribed
  \/ Close

Spec == Init /\ [][Next]_vars

\* The same, where every step of the protocol happens sooner or later
FairSpec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(ServerRuns) /\ WF_vars(Reply) /\ WF_vars(Invalidated)
  /\ WF_vars(MainCloses) /\ WF_vars(MainConnects)
  /\ WF_vars(SubCloses) /\ WF_vars(SubConnects) /\ WF_vars(Subscribed)
  /\ WF_vars(StaleSubscribed)

Coherent ==
  (ready /\ cache /= -1 /\ cache /= value) => (pendingInv > 0 \/ main = "dead" \/ sub = "dead")

ReadYourWrites == (ready /\ cache /= -1) => cache >= acked

\* After close() a late reply can clear `ready` with a result still in memory.
\* Memory is never used again then.
CacheOnlyWhenReady == (~ready /\ ~closed) => cache = -1

ReadyMeansTracking ==
  (ready /\ main = "up" /\ sub = "up") => (srvTracking = subId /\ subscriberId = subId)

NothingAfterQuit == \A i \in 1..Len(cmds) : cmds[i].op = "quit" => i = Len(cmds)

Recovers == <>[](ready \/ closed)
====
