--------------------------- MODULE NormadDeleteFenced ---------------------------
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
    TwoNodes,
    MaxHandles,
    MaxCommitters,
    AllowEvict,
    AllowHang,
    RequestTimeout,
    MaxRetries,
    Permit,
    WriteBound,
    FixHead,
    Plant

Plants == {"none", "shortWait", "noMarkerCheck", "markerOrder", "noRetryWait"}

NodeSeq == IF TwoNodes THEN <<"a", "b">> ELSE <<"a">>
Nodes == {NodeSeq[i] : i \in 1..Len(NodeSeq)}
DelNode == NodeSeq[1]
Handles == 1..MaxHandles
Committers == 1..MaxCommitters
NoNode == "none"
Horizon == IF Plant = "shortWait" THEN Permit + WriteBound - 1 ELSE Permit + WriteBound

VARIABLES
    marker, deleting, data, headEpoch,
    reg, cur, nextH, hNode, hSlot, hCom, hStarted, hGhost,
    nPermit, nPend,
    nextC, cHandle, cEpoch, cFence, task, td,
    req,
    dpc, dH, dTimer, retries,
    createLock, cr,
    delDone, lateWrites

storeVars == <<marker, deleting, data, headEpoch>>
handleVars == <<reg, cur, nextH, hNode, hSlot, hCom, hStarted, hGhost>>
permitVars == <<nPermit, nPend>>
comVars == <<nextC, cHandle, cEpoch, cFence, task, td>>
delVars == <<dpc, dH, dTimer, retries>>
vars == <<storeVars, handleVars, permitVars, comVars, req, delVars, createLock, cr, delDone, lateWrites>>

ReqStates == {"idle", "hold", "com", "past", "fly", "ufly", "hung"}
Flying == {"fly", "ufly"}
IdleReq == [st |-> "idle", h |-> 0, c |-> 0, d |-> 0]

Init ==
    /\ Plant \in Plants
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
    /\ nPermit = [n \in Nodes |-> 0]
    /\ nPend = [n \in Nodes |-> -1]
    /\ nextC = 1
    /\ cHandle = [c \in Committers |-> 0]
    /\ cEpoch = [c \in Committers |-> 0]
    /\ cFence = [c \in Committers |-> "open"]
    /\ task = [c \in Committers |-> "none"]
    /\ td = [c \in Committers |-> 0]
    /\ req = [n \in Nodes |-> IdleReq]
    /\ dpc = "idle"
    /\ dH = 0
    /\ dTimer = 0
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
    /\ nPermit \in [Nodes -> 0..Permit]
    /\ nPend \in [Nodes -> -1..Permit]
    /\ cFence \in [Committers -> {"open", "fenced", "retired"}]
    /\ task \in [Committers -> {"none", "run", "past", "fly"}]
    /\ td \in [Committers -> 0..WriteBound]
    /\ req \in [Nodes -> [st : ReqStates, h : 0..MaxHandles, c : 0..MaxCommitters, d : 0..WriteBound]]
    /\ dpc \in {"idle", "has", "marked", "wait", "objects", "markers", "markers2", "done"}
    /\ dTimer \in 0..Horizon
    /\ createLock \in {"free", "del"}
    /\ cr \in {"pending", "done"}
    /\ lateWrites \subseteq {"commit", "unfenced", "ghost"}

DelHolds == dpc \in {"has", "marked"}

Busy(n) ==
    \/ req[n].st \notin {"idle", "hung"}
    \/ \E c \in Committers : task[c] # "none" /\ hNode[cHandle[c]] = n

HasPermit(h) == nPermit[hNode[h]] > 0

HeadVisible(h) == data \/ (hGhost[h] /\ ~FixHead)

Ghost(h) == IF FixHead THEN hGhost ELSE [hGhost EXCEPT ![h] = TRUE]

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
    /\ req' = [req EXCEPT ![n] = [st |-> "hold", h |-> cur[n], c |-> 0, d |-> 0]]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqStartReopen(n) ==
    /\ req[n].st = "idle"
    /\ \/ reg[n] = "evicted"
       \/ /\ reg[n] = "unknown"
          /\ ~(n = DelNode /\ createLock = "del")
          /\ marker /\ ~deleting
    /\ NewHandle(n)
    /\ reg' = [reg EXCEPT ![n] = "open"]
    /\ cur' = [cur EXCEPT ![n] = nextH]
    /\ req' = [req EXCEPT ![n] = [st |-> "hold", h |-> nextH, c |-> 0, d |-> 0]]
    /\ UNCHANGED <<storeVars, hSlot, hCom, hStarted, hGhost, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqCommitterExisting(n) ==
    LET h == req[n].h IN
    /\ req[n].st = "hold"
    /\ hSlot[h] = "running"
    /\ cFence[hCom[h]] = "open"
    /\ req' = [req EXCEPT ![n].st = "com", ![n].c = hCom[h]]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqCommitterRetired(n) ==
    /\ req[n].st = "hold"
    /\ hSlot[req[n].h] = "retired"
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqCommitterStart(n) ==
    LET h == req[n].h IN
    /\ req[n].st = "hold"
    /\ \/ hSlot[h] = "stopped"
       \/ hSlot[h] = "running" /\ cFence[hCom[h]] # "open"
    /\ HeadVisible(h)
    /\ HasPermit(h)
    /\ nextC <= MaxCommitters
    /\ headEpoch < MaxCommitters
    /\ nextC' = nextC + 1
    /\ cHandle' = [cHandle EXCEPT ![nextC] = h]
    /\ cEpoch' = [cEpoch EXCEPT ![nextC] = headEpoch + 1]
    /\ headEpoch' = headEpoch + 1
    /\ Land(h, "commit")
    /\ hGhost' = Ghost(h)
    /\ hSlot' = [hSlot EXCEPT ![h] = "running"]
    /\ hCom' = [hCom EXCEPT ![h] = nextC]
    /\ hStarted' = [hStarted EXCEPT ![h] = @ \cup {nextC}]
    /\ req' = [req EXCEPT ![n].st = "com", ![n].c = nextC]
    /\ UNCHANGED <<marker, deleting, reg, cur, nextH, hNode, permitVars, cFence, task, td, delVars, createLock, cr, delDone>>

ReqCommitterNoHead(n) ==
    LET h == req[n].h IN
    /\ req[n].st = "hold"
    /\ \/ hSlot[h] = "stopped"
       \/ hSlot[h] = "running" /\ cFence[hCom[h]] # "open"
    /\ ~HeadVisible(h)
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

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
    /\ UNCHANGED <<storeVars, handleVars, permitVars, nextC, cHandle, cEpoch, task, td, delVars, createLock, cr, delDone>>

ReqIssue(n) ==
    LET c == req[n].c IN
    /\ req[n].st = "past"
    /\ req' = IF HasPermit(cHandle[c])
              THEN [req EXCEPT ![n].st = "fly", ![n].d = WriteBound]
              ELSE [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqLand(n) ==
    LET c == req[n].c IN
    /\ req[n].st = "fly"
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ IF cEpoch[c] >= headEpoch
       THEN /\ Land(cHandle[c], "commit")
            /\ hGhost' = Ghost(cHandle[c])
            /\ \/ task' = task
               \/ task[c] = "none" /\ task' = [task EXCEPT ![c] = "run"]
            /\ UNCHANGED cFence
       ELSE /\ cFence' = [cFence EXCEPT ![c] = "fenced"]
            /\ UNCHANGED <<data, lateWrites, hGhost, task>>
    /\ UNCHANGED <<marker, deleting, headEpoch, reg, cur, nextH, hNode, hSlot, hCom, hStarted, permitVars, nextC, cHandle, cEpoch, td, delVars, createLock, cr, delDone>>

ReqUnfencedIssue(n) ==
    /\ req[n].st = "hold"
    /\ req' = IF HasPermit(req[n].h)
              THEN [req EXCEPT ![n].st = "ufly", ![n].d = WriteBound]
              ELSE [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqUnfencedLand(n) ==
    /\ req[n].st = "ufly"
    /\ Land(req[n].h, "unfenced")
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<marker, deleting, headEpoch, handleVars, permitVars, comVars, delVars, createLock, cr, delDone>>

ReqEnd(n) ==
    /\ req[n].st = "hold"
    /\ req' = [req EXCEPT ![n] = IdleReq]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqHang(n) ==
    /\ AllowHang
    /\ req[n].st = "hold"
    /\ req' = [req EXCEPT ![n].st = "hung"]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

ReqTimeout(n) ==
    /\ RequestTimeout
    /\ req[n].st = "hung"
    /\ req' = [req EXCEPT ![n].st = "hold"]
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, delVars, createLock, cr, delDone, lateWrites>>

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
    /\ UNCHANGED <<storeVars, reg, cur, nextH, hNode, hStarted, hGhost, permitVars, nextC, cHandle, cEpoch, cFence, td, req, delVars, createLock, cr, delDone, lateWrites>>

EvictHandle(n) ==
    LET h == cur[n] IN
    /\ AllowEvict
    /\ reg[n] = "open"
    /\ nextH + Cardinality({m \in Nodes : reg[m] = "evicted"}) <= MaxHandles
    /\ ~\E m \in Nodes : req[m].st # "idle" /\ req[m].h = h
    /\ ~(DelHolds /\ dH = h)
    /\ reg' = [reg EXCEPT ![n] = "evicted"]
    /\ cur' = [cur EXCEPT ![n] = 0]
    /\ UNCHANGED <<storeVars, nextH, hNode, hSlot, hCom, hStarted, hGhost, permitVars, comVars, req, delVars, createLock, cr, delDone, lateWrites>>

TaskCheck(c) ==
    /\ task[c] = "run"
    /\ IF cFence[c] = "open" /\ cEpoch[c] >= headEpoch /\ HeadVisible(cHandle[c])
       THEN /\ task' = [task EXCEPT ![c] = "past"]
            /\ UNCHANGED cFence
       ELSE /\ task' = [task EXCEPT ![c] = "none"]
            /\ cFence' = IF cFence[c] = "open" /\ cEpoch[c] < headEpoch
                         THEN [cFence EXCEPT ![c] = "fenced"] ELSE cFence
    /\ UNCHANGED <<storeVars, handleVars, permitVars, nextC, cHandle, cEpoch, td, req, delVars, createLock, cr, delDone, lateWrites>>

TaskIssue(c) ==
    /\ task[c] = "past"
    /\ IF HasPermit(cHandle[c])
       THEN /\ task' = [task EXCEPT ![c] = "fly"]
            /\ td' = [td EXCEPT ![c] = WriteBound]
       ELSE /\ task' = [task EXCEPT ![c] = "none"]
            /\ UNCHANGED td
    /\ UNCHANGED <<storeVars, handleVars, permitVars, nextC, cHandle, cEpoch, cFence, req, delVars, createLock, cr, delDone, lateWrites>>

TaskLand(c) ==
    /\ task[c] = "fly"
    /\ task' = [task EXCEPT ![c] = "none"]
    /\ td' = [td EXCEPT ![c] = 0]
    /\ IF cEpoch[c] >= headEpoch
       THEN /\ Land(cHandle[c], "commit")
            /\ hGhost' = Ghost(cHandle[c])
            /\ UNCHANGED cFence
       ELSE /\ cFence' = [cFence EXCEPT ![c] = "fenced"]
            /\ UNCHANGED <<data, lateWrites, hGhost>>
    /\ UNCHANGED <<marker, deleting, headEpoch, reg, cur, nextH, hNode, hSlot, hCom, hStarted, permitVars, nextC, cHandle, cEpoch, req, delVars, createLock, cr, delDone>>

RenewStart(n) ==
    /\ Busy(n)
    /\ nPend[n] = -1
    /\ nPermit[n] < Permit
    /\ ~deleting
    /\ IF Plant = "noMarkerCheck"
       THEN /\ nPermit' = [nPermit EXCEPT ![n] = Permit]
            /\ UNCHANGED nPend
       ELSE /\ nPend' = [nPend EXCEPT ![n] = Permit]
            /\ UNCHANGED nPermit
    /\ UNCHANGED <<storeVars, handleVars, comVars, req, delVars, createLock, cr, delDone, lateWrites>>

RenewEnd(n) ==
    /\ nPend[n] >= 0
    /\ nPermit' = IF marker /\ nPend[n] > nPermit[n]
                  THEN [nPermit EXCEPT ![n] = nPend[n]] ELSE nPermit
    /\ nPend' = [nPend EXCEPT ![n] = -1]
    /\ UNCHANGED <<storeVars, handleVars, comVars, req, delVars, createLock, cr, delDone, lateWrites>>

Dec(x) == IF x > 0 THEN x - 1 ELSE x

WriteDue ==
    \/ \E n \in Nodes : req[n].st \in Flying /\ req[n].d = 0
    \/ \E c \in Committers : task[c] = "fly" /\ td[c] = 0

TimerRunning ==
    \/ dTimer > 0
    \/ \E n \in Nodes : nPermit[n] > 0 \/ nPend[n] > 0
    \/ \E n \in Nodes : req[n].st \in Flying
    \/ \E c \in Committers : task[c] = "fly"

Tick ==
    /\ ~WriteDue
    /\ TimerRunning
    /\ nPermit' = [n \in Nodes |-> Dec(nPermit[n])]
    /\ nPend' = [n \in Nodes |-> Dec(nPend[n])]
    /\ td' = [c \in Committers |-> IF task[c] = "fly" THEN td[c] - 1 ELSE td[c]]
    /\ req' = [n \in Nodes |-> IF req[n].st \in Flying THEN [req[n] EXCEPT !.d = @ - 1] ELSE req[n]]
    /\ dTimer' = Dec(dTimer)
    /\ UNCHANGED <<storeVars, handleVars, nextC, cHandle, cEpoch, cFence, task, dpc, dH, retries, createLock, cr, delDone, lateWrites>>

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
    /\ UNCHANGED <<storeVars, hSlot, hCom, hStarted, hGhost, permitVars, comVars, req, dTimer, retries, cr, delDone, lateWrites>>

DelMark ==
    /\ dpc = "has"
    /\ deleting' = TRUE
    /\ dTimer' = Horizon
    /\ dpc' = "marked"
    /\ UNCHANGED <<marker, data, headEpoch, handleVars, permitVars, comVars, req, dH, retries, createLock, cr, delDone, lateWrites>>

DelRetire ==
    /\ dpc = "marked"
    /\ IF dH = 0
       THEN /\ dpc' = IF Plant = "noRetryWait" THEN "objects" ELSE "wait"
            /\ UNCHANGED <<hSlot, hCom, hStarted, cFence>>
       ELSE /\ hSlot' = [hSlot EXCEPT ![dH] = "retired"]
            /\ hCom' = [hCom EXCEPT ![dH] = 0]
            /\ cFence' = [c \in Committers |-> IF c \in hStarted[dH] THEN "retired" ELSE cFence[c]]
            /\ hStarted' = [hStarted EXCEPT ![dH] = {}]
            /\ dpc' = "wait"
    /\ UNCHANGED <<storeVars, reg, cur, nextH, hNode, hGhost, permitVars, nextC, cHandle, cEpoch, task, td, req, dH, dTimer, retries, createLock, cr, delDone, lateWrites>>

DelWaitOver ==
    /\ dpc = "wait"
    /\ dTimer = 0
    /\ dpc' = "objects"
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, req, dH, dTimer, retries, createLock, cr, delDone, lateWrites>>

DelAbort ==
    /\ RequestTimeout
    /\ dpc \notin {"idle", "done"}
    /\ dpc' = "idle"
    /\ dH' = 0
    /\ dTimer' = 0
    /\ retries' = retries + 1
    /\ createLock' = "free"
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, req, cr, delDone, lateWrites>>

DelObjects ==
    /\ dpc = "objects"
    /\ data' = FALSE
    /\ dpc' = "markers"
    /\ UNCHANGED <<marker, deleting, headEpoch, handleVars, permitVars, comVars, req, dH, dTimer, retries, createLock, cr, delDone, lateWrites>>

DelMarker1 ==
    /\ dpc = "markers"
    /\ IF Plant = "markerOrder"
       THEN /\ deleting' = FALSE /\ UNCHANGED marker
       ELSE /\ marker' = FALSE /\ UNCHANGED deleting
    /\ dpc' = "markers2"
    /\ UNCHANGED <<data, headEpoch, handleVars, permitVars, comVars, req, dH, dTimer, retries, createLock, cr, delDone, lateWrites>>

DelMarker2 ==
    /\ dpc = "markers2"
    /\ marker' = FALSE
    /\ deleting' = FALSE
    /\ delDone' = TRUE
    /\ dpc' = "done"
    /\ createLock' = "free"
    /\ UNCHANGED <<data, headEpoch, handleVars, permitVars, comVars, req, dH, dTimer, retries, cr, lateWrites>>

CreateGetsLock ==
    /\ cr = "pending"
    /\ createLock = "free"
    /\ cr' = "done"
    /\ UNCHANGED <<storeVars, handleVars, permitVars, comVars, req, delVars, createLock, delDone, lateWrites>>

NodeStep(n) ==
    \/ ReqStartOpen(n) \/ ReqStartReopen(n)
    \/ ReqCommitterExisting(n) \/ ReqCommitterRetired(n)
    \/ ReqCommitterStart(n) \/ ReqCommitterNoHead(n)
    \/ ReqCheck(n) \/ ReqIssue(n) \/ ReqLand(n)
    \/ ReqUnfencedIssue(n) \/ ReqUnfencedLand(n) \/ ReqEnd(n)
    \/ ReqHang(n) \/ ReqTimeout(n)
    \/ EvictCommitter(n) \/ EvictHandle(n)

DelStep ==
    \/ DelStart \/ DelMark \/ DelRetire \/ DelWaitOver \/ DelAbort
    \/ DelObjects \/ DelMarker1 \/ DelMarker2

Next ==
    \/ \E n \in Nodes : NodeStep(n)
    \/ \E c \in Committers : TaskCheck(c) \/ TaskIssue(c) \/ TaskLand(c)
    \/ \E n \in Nodes : RenewStart(n) \/ RenewEnd(n)
    \/ Tick
    \/ DelStep
    \/ CreateGetsLock

Fairness ==
    /\ \A n \in Nodes :
        /\ WF_vars(ReqEnd(n))
        /\ WF_vars(ReqCommitterRetired(n))
        /\ WF_vars(ReqCommitterNoHead(n))
        /\ WF_vars(ReqCheck(n))
        /\ WF_vars(ReqIssue(n))
        /\ WF_vars(ReqLand(n))
        /\ WF_vars(ReqUnfencedLand(n))
        /\ WF_vars(ReqTimeout(n))
    /\ \A c \in Committers :
        WF_vars(TaskCheck(c)) /\ WF_vars(TaskIssue(c)) /\ WF_vars(TaskLand(c))
    /\ \A n \in Nodes : WF_vars(RenewEnd(n))
    /\ WF_vars(Tick)
    /\ WF_vars(DelStart) /\ WF_vars(DelMark) /\ WF_vars(DelRetire)
    /\ WF_vars(DelWaitOver) /\ WF_vars(DelObjects)
    /\ WF_vars(DelMarker1) /\ WF_vars(DelMarker2)
    /\ WF_vars(CreateGetsLock)

Spec == Init /\ [][Next]_vars /\ Fairness

NoWriteAfterDelete == lateWrites \cap {"commit", "unfenced"} = {}

NoCommitAfterDelete == "commit" \notin lateWrites

NoCommitIntoEmptyPrefix == "ghost" \notin lateWrites

DeleteLeavesNothing == delDone => (~data /\ ~marker /\ ~deleting)

DeleteCompletes == <>delDone

DeleteResolves == <>(delDone \/ (retries > MaxRetries /\ dpc = "idle"))

LockReleased == (createLock = "del") ~> (createLock = "free")

CreateNotStarved == (cr = "pending") ~> (cr = "done")

=============================================================================
