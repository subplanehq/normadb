------------------------------ MODULE GcLiveness ------------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    MaxTx,
    Files,
    MaxTime,
    Retention,
    Grace,
    Ttl,
    GcSkew,
    MaxWriterDelay,
    MaxRead,
    AllowRenew,
    LeaseCanFail,
    AllowPins,
    AtomicPin,
    PlantIgnoreLeases

VARIABLES
    now, head, named, ctime,
    exists, mtime, used,
    wFile, wStart,
    lease, rpc, rtx, rStart, rProt,
    pins, ppc, ptx,
    plan, plannedAt, gpc, cand, settledBy,
    readMiss

storeVars == <<head, named, ctime, exists, mtime, used>>
writerVars == <<wFile, wStart>>
readerVars == <<lease, rpc, rtx, rStart, rProt>>
pinVars == <<pins, ppc, ptx>>
gcVars == <<plan, plannedAt, gpc, cand, settledBy>>
vars == <<now, storeVars, writerVars, readerVars, pinVars, gcVars, readMiss>>

Txs == 1..MaxTx
NoLease == [tx |-> 0, lm |-> 0]

Init ==
    /\ now = 0
    /\ head = 1
    /\ named = [t \in Txs |-> IF t = 1 THEN {CHOOSE f \in Files : TRUE} ELSE {}]
    /\ ctime = [t \in Txs |-> 0]
    /\ exists = {CHOOSE f \in Files : TRUE}
    /\ mtime = [f \in Files |-> 0]
    /\ used = {CHOOSE f \in Files : TRUE}
    /\ wFile = 0
    /\ wStart = 0
    /\ lease = NoLease
    /\ rpc = "idle"
    /\ rtx = 0
    /\ rStart = 0
    /\ rProt = FALSE
    /\ pins = {}
    /\ ppc = "idle"
    /\ ptx = 0
    /\ plan = {}
    /\ plannedAt = 0
    /\ gpc = "idle"
    /\ cand = {}
    /\ settledBy = 0
    /\ readMiss = FALSE

GcNow == now + GcSkew

Min(S) == CHOOSE x \in S : \A y \in S : x <= y

RetFloorAt(clock) ==
    LET kept == {t \in 1..head : ctime[t] + Retention >= clock}
    IN IF kept = {} THEN head ELSE Min(kept)

LeaseLive(clock) == ~PlantIgnoreLeases /\ lease.tx # 0 /\ clock <= lease.lm + Ttl

FloorAt(clock) ==
    LET r == RetFloorAt(clock)
    IN IF LeaseLive(clock) /\ lease.tx < r THEN lease.tx ELSE r

LiveAt(clock) ==
    (UNION {named[t] : t \in FloorAt(clock)..head}) \cup (UNION {named[p] : p \in pins})

Tick ==
    /\ now < MaxTime
    /\ wFile = 0 \/ now + 1 <= wStart + MaxWriterDelay
    /\ rpc = "idle" \/ now + 1 <= rStart + MaxRead
    /\ now' = now + 1
    /\ UNCHANGED <<storeVars, writerVars, readerVars, pinVars, gcVars, readMiss>>

Upload ==
    /\ wFile = 0
    /\ head < MaxTx
    /\ \E f \in Files \ used :
        /\ exists' = exists \cup {f}
        /\ used' = used \cup {f}
        /\ mtime' = [mtime EXCEPT ![f] = now]
        /\ wFile' = f
    /\ wStart' = now
    /\ UNCHANGED <<now, head, named, ctime, readerVars, pinVars, gcVars, readMiss>>

Commit ==
    /\ wFile # 0
    /\ \E drop \in SUBSET named[head] :
        named' = [named EXCEPT ![head + 1] = (named[head] \ drop) \cup {wFile}]
    /\ ctime' = [ctime EXCEPT ![head + 1] = now]
    /\ head' = head + 1
    /\ wFile' = 0
    /\ UNCHANGED <<now, exists, mtime, used, wStart, readerVars, pinVars, gcVars, readMiss>>

ReaderChoose ==
    /\ rpc = "idle"
    /\ \E t \in 1..head : rtx' = t
    /\ rStart' = now
    /\ rpc' = "chosen"
    /\ UNCHANGED <<now, storeVars, writerVars, lease, rProt, pinVars, gcVars, readMiss>>

ReaderLease ==
    /\ rpc = "chosen"
    /\ \/ /\ lease' = [tx |-> rtx, lm |-> now]
          /\ rProt' = (rtx >= RetFloorAt(now))
       \/ /\ LeaseCanFail
          /\ lease' = lease
          /\ rProt' = (rtx >= RetFloorAt(now))
    /\ rpc' = "reading"
    /\ UNCHANGED <<now, storeVars, writerVars, rtx, rStart, pinVars, gcVars, readMiss>>

ReaderRenew ==
    /\ AllowRenew
    /\ rpc = "reading"
    /\ lease' = [tx |-> rtx, lm |-> now]
    /\ UNCHANGED <<now, storeVars, writerVars, rpc, rtx, rStart, rProt, pinVars, gcVars, readMiss>>

ReaderRead ==
    /\ rpc = "reading"
    /\ readMiss' = (readMiss \/ (rProt /\ ~(named[rtx] \subseteq exists)))
    /\ rpc' = "idle"
    /\ rtx' = 0
    /\ rProt' = FALSE
    /\ UNCHANGED <<now, storeVars, writerVars, lease, rStart, pinVars, gcVars>>

PinCheck ==
    /\ AllowPins
    /\ ppc = "idle"
    /\ \E t \in 1..head :
        /\ t \notin pins
        /\ named[t] \subseteq exists
        /\ IF AtomicPin
           THEN /\ pins' = pins \cup {t}
                /\ ptx' = 0
                /\ ppc' = "idle"
           ELSE /\ ptx' = t
                /\ ppc' = "checked"
                /\ pins' = pins
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, gcVars, readMiss>>

PinPut ==
    /\ ppc = "checked"
    /\ pins' = pins \cup {ptx}
    /\ ppc' = "idle"
    /\ ptx' = 0
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, gcVars, readMiss>>

GcPlan ==
    /\ gpc = "idle"
    /\ plan = {}
    /\ plan' = exists \ LiveAt(GcNow)
    /\ plan' # {}
    /\ plannedAt' = GcNow
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pinVars, gpc, cand, settledBy, readMiss>>

GcSweepStart ==
    /\ gpc = "idle"
    /\ plan # {}
    /\ GcNow >= plannedAt + Grace
    /\ cand' = plan \ LiveAt(GcNow)
    /\ settledBy' = IF GcNow >= Grace THEN GcNow - Grace ELSE 0
    /\ gpc' = "sweep"
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pinVars, plan, plannedAt, readMiss>>

GcDelete ==
    /\ gpc = "sweep"
    /\ \E f \in cand :
        /\ cand' = cand \ {f}
        /\ exists' = IF f \in exists /\ mtime[f] <= settledBy
                     THEN exists \ {f} ELSE exists
    /\ UNCHANGED <<now, head, named, ctime, mtime, used, writerVars, readerVars, pinVars, plan, plannedAt, gpc, settledBy, readMiss>>

GcSweepEnd ==
    /\ gpc = "sweep"
    /\ cand = {}
    /\ plan' = {}
    /\ gpc' = "idle"
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pinVars, plannedAt, cand, settledBy, readMiss>>

Next ==
    \/ Tick \/ Upload \/ Commit
    \/ ReaderChoose \/ ReaderLease \/ ReaderRenew \/ ReaderRead
    \/ PinCheck \/ PinPut
    \/ GcPlan \/ GcSweepStart \/ GcDelete \/ GcSweepEnd

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ now \in 0..MaxTime
    /\ head \in Txs
    /\ exists \subseteq Files
    /\ plan \subseteq Files
    /\ cand \subseteq Files
    /\ rpc \in {"idle", "chosen", "reading"}
    /\ gpc \in {"idle", "sweep"}

HeadIntact == named[head] \subseteq exists

RetainedIntact == \A t \in RetFloorAt(GcNow)..head : named[t] \subseteq exists

PinnedIntact == \A p \in pins : named[p] \subseteq exists

ProtectedReadsSafe == ~readMiss

=============================================================================
