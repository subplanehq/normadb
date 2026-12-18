---------------------------- MODULE NormadLifecycle ----------------------------
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
    TwoNodes,
    MaxHandles,
    MaxCommitters,
    AllowEvict,
    AllowHang,
    RequestTimeout,
    MaxRetries,
    PlantNoWait

NodeSeq == IF TwoNodes THEN <<"a", "b">> ELSE <<"a">>
Nodes == {NodeSeq[i] : i \in 1..Len(NodeSeq)}
DelNode == NodeSeq[1]
Handles == 1..MaxHandles
Committers == 1..MaxCommitters
NoNode == "none"

VARIABLES
    marker, deleting, data, headEpoch,
    reg, cur, nextH, hNode, hSlot, hCom, hStarted, hGhost,
    nextC, cHandle, cEpoch, cFence, task,
    req,
    dpc, dH, dWait, retries,
    createLock, cr,
    delDone, lateWrites

storeVars == <<marker, deleting, data, headEpoch>>
handleVars == <<reg, cur, nextH, hNode, hSlot, hCom, hStarted, hGhost>>
comVars == <<nextC, cHandle, cEpoch, cFence, task>>
delVars == <<dpc, dH, dWait, retries>>
vars == <<storeVars, handleVars, comVars, req, delVars, createLock, cr, delDone, lateWrites>>

ReqStates == {"idle", "hold", "com", "past", "hung"}
IdleReq == [st |-> "idle", h |-> 0, c |-> 0]

Init ==
    /\ marker = TRUE
    /\ deleting = FALSE
    /\ data = TRUE
    /\ headEpoch = 0
    /\ reg = [n \in Nodes |-> "open"]
    /\ cur = [n \in Nodes |-> CHOOSE i \in 1..Len(NodeSeq) : NodeSeq[i] = n]
    /\ nextH = Len(NodeSeq) + 1
    /\ hNode = [h \in Handles |-> IF h <= Len(NodeSeq) THEN NodeSeq[h] ELSE NoNode]
    /\ hSlot = [h \in Handles |-> "stopped"]
    /\ hCom = [h \in Handles |-> 0]
    /\ hStarted = [h \in Handles |-> {}]
    /\ hGhost = [h \in Handles |-> FALSE]
    /\ nextC = 1
    /\ cHandle = [c \in Committers |-> 0]
    /\ cEpoch = [c \in Committers |-> 0]
    /\ cFence = [c \in Committers |-> "open"]
    /\ task = [c \in Committers |-> "none"]
    /\ req = [n \in Nodes |-> IdleReq]
    /\ dpc = "idle"
    /\ dH = 0
    /\ dWait = {}
    /\ retries = 0
    /\ createLock = "free"
    /\ cr = "pending"
    /\ delDone = FALSE
    /\ lateWrites = {}

TypeOK ==
    /\ marker \in BOOLEAN /\ deleting \in BOOLEAN /\ data \in BOOLEAN
    /\ headEpoch \in 0..MaxCommitters
    /\ reg \in [Nodes -> {"open", "evicted", "unknown"}]
    /\ cur \in [Nodes -> 0..MaxHandles]
    /\ hSlot \in [Handles -> {"stopped", "running", "retired"}]
    /\ hCom \in [Handles -> 0..MaxCommitters]
    /\ hStarted \in [Handles -> SUBSET Committers]
    /\ cFence \in [Committers -> {"open", "fenced", "retired"}]
    /\ task \in [Committers -> {"none", "run", "past"}]
    /\ req \in [Nodes -> [st : ReqStates, h : 0..MaxHandles, c : 0..MaxCommitters]]
    /\ dpc \in {"idle", "has", "marked", "wait", "objects", "markers", "done"}
    /\ createLock \in {"free", "del"}
    /\ cr \in {"pending", "done"}
    /\ lateWrites \subseteq {"commit", "unfenced", "ghost"}

DelHolds == dpc \in {"has", "marked"}

HandleHeld(h) ==
    \/ \E n \in Nodes : cur[n] = h
    \/ \E n \in Nodes : req[n].st # "idle" /\ req[n].h = h
    \/ (DelHolds /\ dH = h)

ComHeld(c) ==
    \/ \E h \in Handles : HandleHeld(h) /\ hSlot[h] = "running" /\ hCom[h] = c
    \/ \E n \in Nodes : req[n].st \in {"com", "past", "hung"} /\ req[n].c = c
    \/ task[c] # "none"

HeadVisible(h) == data \/ hGhost[h]

Land(h, kind) ==
    /\ data' = TRUE
    /\ lateWrites' = IF delDone THEN lateWrites \cup {kind} ELSE lateWrites

NewHandle(n) ==
    /\ nextH <= MaxHandles
    /\ hNode' = [hNode EXCEPT ![nextH] = n]
    /\ nextH' = nextH + 1

ReqStartOpen(n) ==
    /\ req[n].st = "idle"
    /\ reg[n] = "open"
    /\ req' = [req EXCEPT ![n] = [st |-> "hold", h |-> cur[n], c |-> 0]]
    /\ UNCHANGED <<storeVars, handleVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqStartReopen(n) ==
    /\ req[n].st = "idle"
    /\ \/ reg[n] = "evicted"
       \/ /\ reg[n] = "unknown"
          /\ ~(n = DelNode /\ createLock = "del")
          /\ marker /\ ~deleting
    /\ NewHandle(n)
    /\ reg' = [reg EXCEPT ![n] = "open"]
    /\ cur' = [cur EXCEPT ![n] = nextH]
    /\ req' = [req EXCEPT ![n] = [st |-> "hold", h |-> nextH, c |-> 0]]
    /\ UNCHANGED <<storeVars, hSlot, hCom, hStarted, hGhost, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqCommitterExisting(n) ==
    LET h == req[n].h IN
    /\ req[n].st = "hold"
    /\ hSlot[h] = "running"
    /\ cFence[hCom[h]] = "open"
    /\ req' = [req EXCEPT ![n].st = "com", ![n].c = hCom[h]]
    /\ UNCHANGED <<storeVars, handleVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqCommitterRetired(n) ==
    /\ req[n].st = "hold"
    /\ hSlot[req[n].h] = "retired"
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<storeVars, handleVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqCommitterStart(n) ==
    LET h == req[n].h IN
    /\ req[n].st = "hold"
    /\ \/ hSlot[h] = "stopped"
       \/ hSlot[h] = "running" /\ cFence[hCom[h]] # "open"
    /\ HeadVisible(h)
    /\ nextC <= MaxCommitters
    /\ headEpoch < MaxCommitters
    /\ nextC' = nextC + 1
    /\ cHandle' = [cHandle EXCEPT ![nextC] = h]
    /\ cEpoch' = [cEpoch EXCEPT ![nextC] = headEpoch + 1]
    /\ headEpoch' = headEpoch + 1
    /\ Land(h, "commit")
    /\ hGhost' = [hGhost EXCEPT ![h] = TRUE]
    /\ hSlot' = [hSlot EXCEPT ![h] = "running"]
    /\ hCom' = [hCom EXCEPT ![h] = nextC]
    /\ hStarted' = [hStarted EXCEPT ![h] = @ \cup {nextC}]
    /\ req' = [req EXCEPT ![n].st = "com", ![n].c = nextC]
    /\ UNCHANGED <<marker, deleting, reg, cur, nextH, hNode, cFence, task, delVars, createLock, cr, delDone>>

ReqCommitterNoHead(n) ==
    LET h == req[n].h IN
    /\ req[n].st = "hold"
    /\ \/ hSlot[h] = "stopped"
       \/ hSlot[h] = "running" /\ cFence[hCom[h]] # "open"
    /\ ~HeadVisible(h)
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<storeVars, handleVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqCheck(n) ==
    LET c == req[n].c IN
    /\ req[n].st = "com"
    /\ IF cFence[c] = "open" /\ cEpoch[c] >= headEpoch /\ HeadVisible(cHandle[c])
       THEN /\ req' = [req EXCEPT ![n].st = "past"]
            /\ lateWrites' = IF delDone /\ ~data THEN lateWrites \cup {"ghost"} ELSE lateWrites
            /\ UNCHANGED cFence
       ELSE /\ req' = [req EXCEPT ![n] = IdleReq]
            /\ cFence' = IF cFence[c] = "open" /\ cEpoch[c] < headEpoch
                         THEN [cFence EXCEPT ![c] = "fenced"] ELSE cFence
            /\ UNCHANGED lateWrites
    /\ UNCHANGED <<storeVars, handleVars, nextC, cHandle, cEpoch, task, delVars, createLock, cr, delDone>>

ReqLand(n) ==
    LET c == req[n].c IN
    /\ req[n].st = "past"
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ IF cEpoch[c] >= headEpoch
       THEN /\ Land(cHandle[c], "commit")
            /\ hGhost' = [hGhost EXCEPT ![cHandle[c]] = TRUE]
            /\ \/ task' = task
               \/ task[c] = "none" /\ task' = [task EXCEPT ![c] = "run"]
            /\ UNCHANGED cFence
       ELSE /\ cFence' = [cFence EXCEPT ![c] = "fenced"]
            /\ UNCHANGED <<data, lateWrites, hGhost, task>>
    /\ UNCHANGED <<marker, deleting, headEpoch, reg, cur, nextH, hNode, hSlot, hCom, hStarted, nextC, cHandle, cEpoch, delVars, createLock, cr, delDone>>

ReqUnfencedWrite(n) ==
    /\ req[n].st = "hold"
    /\ Land(req[n].h, "unfenced")
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<marker, deleting, headEpoch, handleVars, comVars, delVars, createLock, cr, delDone>>

ReqEnd(n) ==
    /\ req[n].st = "hold"
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<storeVars, handleVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqHang(n) ==
    /\ AllowHang
    /\ req[n].st = "hold"
    /\ req' = [req EXCEPT ![n].st = "hung"]
    /\ UNCHANGED <<storeVars, handleVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqTimeout(n) ==
    /\ RequestTimeout
    /\ req[n].st = "hung"
    /\ req' = [req EXCEPT ![n].st = "hold"]
    /\ UNCHANGED <<storeVars, handleVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

EvictCommitter(n) ==
    LET h == cur[n]
        c == hCom[h] IN
    /\ AllowEvict
    /\ h # 0
    /\ hSlot[h] = "running"
    /\ ~\E m \in Nodes : req[m].st # "idle" /\ (req[m].h = h \/ req[m].c = c)
    /\ task[c] = "none"
    /\ hSlot' = [hSlot EXCEPT ![h] = "stopped"]
    /\ hCom' = [hCom EXCEPT ![h] = 0]
    /\ \/ task' = task
       \/ task' = [task EXCEPT ![c] = "run"]
    /\ UNCHANGED <<storeVars, reg, cur, nextH, hNode, hStarted, hGhost, nextC, cHandle, cEpoch, cFence, req, delVars, createLock, cr, delDone, lateWrites>>

EvictHandle(n) ==
    LET h == cur[n] IN
    /\ AllowEvict
    /\ reg[n] = "open"
    /\ ~\E m \in Nodes : req[m].st # "idle" /\ req[m].h = h
    /\ ~(DelHolds /\ dH = h)
    /\ reg' = [reg EXCEPT ![n] = "evicted"]
    /\ cur' = [cur EXCEPT ![n] = 0]
    /\ UNCHANGED <<storeVars, nextH, hNode, hSlot, hCom, hStarted, hGhost, comVars, req, delVars, createLock, cr, delDone, lateWrites>>

TaskCheck(c) ==
    /\ task[c] = "run"
    /\ IF cFence[c] = "open" /\ cEpoch[c] >= headEpoch /\ HeadVisible(cHandle[c])
       THEN /\ task' = [task EXCEPT ![c] = "past"]
            /\ UNCHANGED cFence
       ELSE /\ task' = [task EXCEPT ![c] = "none"]
            /\ cFence' = IF cFence[c] = "open" /\ cEpoch[c] < headEpoch
                         THEN [cFence EXCEPT ![c] = "fenced"] ELSE cFence
    /\ UNCHANGED <<storeVars, handleVars, nextC, cHandle, cEpoch, req, delVars, createLock, cr, delDone, lateWrites>>

TaskLand(c) ==
    /\ task[c] = "past"
    /\ task' = [task EXCEPT ![c] = "none"]
    /\ IF cEpoch[c] >= headEpoch
       THEN /\ Land(cHandle[c], "commit")
            /\ hGhost' = [hGhost EXCEPT ![cHandle[c]] = TRUE]
            /\ UNCHANGED cFence
       ELSE /\ cFence' = [cFence EXCEPT ![c] = "fenced"]
            /\ UNCHANGED <<data, lateWrites, hGhost>>
    /\ UNCHANGED <<marker, deleting, headEpoch, reg, cur, nextH, hNode, hSlot, hCom, hStarted, nextC, cHandle, cEpoch, req, delVars, createLock, cr, delDone>>

DelStart ==
    LET n == DelNode IN
    /\ dpc = "idle"
    /\ createLock = "free"
    /\ retries <= MaxRetries
    /\ \/ /\ reg[n] = "open"
          /\ dH' = cur[n]
          /\ UNCHANGED <<nextH, hNode>>
       \/ /\ reg[n] = "evicted"
          /\ NewHandle(n)
          /\ dH' = nextH
       \/ /\ reg[n] = "unknown"
          /\ marker \/ deleting
          /\ dH' = 0
          /\ UNCHANGED <<nextH, hNode>>
    /\ reg' = [reg EXCEPT ![n] = "unknown"]
    /\ cur' = [cur EXCEPT ![n] = 0]
    /\ createLock' = "del"
    /\ dpc' = "has"
    /\ UNCHANGED <<storeVars, hSlot, hCom, hStarted, hGhost, comVars, req, dWait, retries, cr, delDone, lateWrites>>

DelMark ==
    /\ dpc = "has"
    /\ deleting' = TRUE
    /\ dpc' = "marked"
    /\ UNCHANGED <<marker, data, headEpoch, handleVars, comVars, req, dH, dWait, retries, createLock, cr, delDone, lateWrites>>

DelRetire ==
    /\ dpc = "marked"
    /\ IF dH = 0
       THEN /\ dpc' = "objects"
            /\ UNCHANGED <<hSlot, hCom, hStarted, cFence, dWait>>
       ELSE /\ hSlot' = [hSlot EXCEPT ![dH] = "retired"]
            /\ hCom' = [hCom EXCEPT ![dH] = 0]
            /\ cFence' = [c \in Committers |-> IF c \in hStarted[dH] THEN "retired" ELSE cFence[c]]
            /\ dWait' = hStarted[dH]
            /\ hStarted' = [hStarted EXCEPT ![dH] = {}]
            /\ dpc' = IF PlantNoWait THEN "objects" ELSE "wait"
    /\ UNCHANGED <<storeVars, reg, cur, nextH, hNode, hGhost, nextC, cHandle, cEpoch, task, req, dH, retries, createLock, cr, delDone, lateWrites>>

DelWaitOver ==
    /\ dpc = "wait"
    /\ ~HandleHeld(dH)
    /\ \A c \in dWait : ~ComHeld(c)
    /\ dpc' = "objects"
    /\ UNCHANGED <<storeVars, handleVars, comVars, req, dH, dWait, retries, createLock, cr, delDone, lateWrites>>

DelAbort ==
    /\ RequestTimeout
    /\ dpc = "wait"
    /\ dpc' = "idle"
    /\ dH' = 0
    /\ dWait' = {}
    /\ retries' = retries + 1
    /\ createLock' = "free"
    /\ UNCHANGED <<storeVars, handleVars, comVars, req, cr, delDone, lateWrites>>

DelObjects ==
    /\ dpc = "objects"
    /\ data' = FALSE
    /\ dpc' = "markers"
    /\ UNCHANGED <<marker, deleting, headEpoch, handleVars, comVars, req, dH, dWait, retries, createLock, cr, delDone, lateWrites>>

DelMarkers ==
    /\ dpc = "markers"
    /\ marker' = FALSE
    /\ deleting' = FALSE
    /\ delDone' = TRUE
    /\ dpc' = "done"
    /\ createLock' = "free"
    /\ UNCHANGED <<data, headEpoch, handleVars, comVars, req, dH, dWait, retries, cr, lateWrites>>

CreateGetsLock ==
    /\ cr = "pending"
    /\ createLock = "free"
    /\ cr' = "done"
    /\ UNCHANGED <<storeVars, handleVars, comVars, req, delVars, createLock, delDone, lateWrites>>

NodeStep(n) ==
    \/ ReqStartOpen(n) \/ ReqStartReopen(n)
    \/ ReqCommitterExisting(n) \/ ReqCommitterRetired(n)
    \/ ReqCommitterStart(n) \/ ReqCommitterNoHead(n)
    \/ ReqCheck(n) \/ ReqLand(n) \/ ReqUnfencedWrite(n) \/ ReqEnd(n)
    \/ ReqHang(n) \/ ReqTimeout(n)
    \/ EvictCommitter(n) \/ EvictHandle(n)

DelStep ==
    DelStart \/ DelMark \/ DelRetire \/ DelWaitOver \/ DelAbort \/ DelObjects \/ DelMarkers

Next ==
    \/ \E n \in Nodes : NodeStep(n)
    \/ \E c \in Committers : TaskCheck(c) \/ TaskLand(c)
    \/ DelStep
    \/ CreateGetsLock

Fairness ==
    /\ \A n \in Nodes :
        /\ WF_vars(ReqEnd(n))
        /\ WF_vars(ReqCommitterRetired(n))
        /\ WF_vars(ReqCommitterNoHead(n))
        /\ WF_vars(ReqCheck(n))
        /\ WF_vars(ReqLand(n))
        /\ WF_vars(ReqTimeout(n))
    /\ \A c \in Committers : WF_vars(TaskCheck(c)) /\ WF_vars(TaskLand(c))
    /\ WF_vars(DelStart) /\ WF_vars(DelMark) /\ WF_vars(DelRetire)
    /\ WF_vars(DelWaitOver) /\ WF_vars(DelObjects) /\ WF_vars(DelMarkers)
    /\ WF_vars(CreateGetsLock)

Spec == Init /\ [][Next]_vars /\ Fairness

NoWriteAfterDelete == lateWrites \cap {"commit", "unfenced"} = {}

NoCommitAfterDelete == "commit" \notin lateWrites

NoCommitIntoEmptyPrefix == "ghost" \notin lateWrites

DeleteLeavesNothing == delDone => (~data /\ ~marker /\ ~deleting)

DeleteCompletes == <>delDone

CreateNotStarved == (cr = "pending") ~> (cr = "done")

=============================================================================
