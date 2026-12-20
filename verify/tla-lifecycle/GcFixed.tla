------------------------------- MODULE GcFixed --------------------------------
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
    AllowReads,
    MaxPinTries,
    StoreClock,
    PinFix,
    Plant

Plants == {"none", "noPlanCheck", "noRecheck", "pinTimeFirst", "settleNode", "leaseNode"}

VARIABLES
    now, head, named, ctime,
    exists, mtime, used,
    wFile, wStart,
    lease, rpc, rtx, rStart, rProt,
    pins, ppc, ptx, pt, tries,
    plan, plannedAt, gpc, cand, settledBy, gt,
    readMiss

storeVars == <<head, named, ctime, exists, mtime, used>>
writerVars == <<wFile, wStart>>
readerVars == <<lease, rpc, rtx, rStart, rProt>>
pinVars == <<pins, ppc, ptx, pt, tries>>
gcVars == <<plan, plannedAt, gpc, cand, settledBy, gt>>
vars == <<now, storeVars, writerVars, readerVars, pinVars, gcVars, readMiss>>

Txs == 1..MaxTx
NoLease == [tx |-> 0, lm |-> 0]

Init ==
    /\ Plant \in Plants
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
    /\ pt = 0
    /\ tries = 0
    /\ plan = {}
    /\ plannedAt = 0
    /\ gpc = "idle"
    /\ cand = {}
    /\ settledBy = 0
    /\ gt = 0
    /\ readMiss = FALSE

NodeNow == now + GcSkew

GcNow == IF StoreClock THEN gt ELSE NodeNow

LeaseClock == IF Plant = "leaseNode" THEN NodeNow ELSE GcNow

SettleClock == IF Plant = "settleNode" THEN NodeNow ELSE GcNow

Min(S) == CHOOSE x \in S : \A y \in S : x <= y

RetFloorAt(clock) ==
    LET kept == {t \in 1..head : ctime[t] + Retention >= clock}
    IN IF kept = {} THEN head ELSE Min(kept)

LeaseLive(clock) == lease.tx # 0 /\ clock <= lease.lm + Ttl

FloorAt(clock, lclock) ==
    LET r == RetFloorAt(clock)
    IN IF LeaseLive(lclock) /\ lease.tx < r THEN lease.tx ELSE r

LiveAt(clock, lclock) ==
    (UNION {named[t] : t \in FloorAt(clock, lclock)..head}) \cup (UNION {named[p] : p \in pins})

Acked == IF ppc \in {"put", "probed"} THEN pins \ {ptx} ELSE pins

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
    /\ AllowReads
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
    /\ ppc = "idle"
    /\ tries < MaxPinTries
    /\ \E t \in 1..head :
        /\ t \notin pins
        /\ named[t] \subseteq exists
        /\ ptx' = t
    /\ pt' = IF Plant = "pinTimeFirst" THEN now ELSE 0
    /\ tries' = tries + 1
    /\ ppc' = "checked"
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pins, gcVars, readMiss>>

PinPut ==
    /\ ppc = "checked"
    /\ ptx \notin pins
    /\ pins' = pins \cup {ptx}
    /\ IF PinFix
       THEN /\ ppc' = "put"
            /\ UNCHANGED <<ptx, pt>>
       ELSE /\ ppc' = "idle"
            /\ ptx' = 0
            /\ pt' = 0
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, tries, gcVars, readMiss>>

PinProbe ==
    /\ ppc = "put"
    /\ pt' = IF Plant = "pinTimeFirst" THEN pt ELSE now
    /\ ppc' = "probed"
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pins, ptx, tries, gcVars, readMiss>>

DuePlanNames(t, clock) ==
    /\ Plant # "noPlanCheck"
    /\ plan \cap named[t] # {}
    /\ plannedAt + Grace <= clock

PinVerify ==
    /\ ppc = "probed"
    /\ LET refuse == \/ DuePlanNames(ptx, pt)
                     \/ (Plant # "noRecheck" /\ ~(named[ptx] \subseteq exists))
       IN pins' = IF refuse THEN pins \ {ptx} ELSE pins
    /\ ppc' = "idle"
    /\ ptx' = 0
    /\ pt' = 0
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, tries, gcVars, readMiss>>

GcProbe ==
    /\ StoreClock
    /\ gpc = "idle"
    /\ gt < now
    /\ gt' = now
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pinVars, plan, plannedAt, gpc, cand, settledBy, readMiss>>

GcPlan ==
    /\ gpc = "idle"
    /\ plan = {}
    /\ plan' = exists \ LiveAt(GcNow, LeaseClock)
    /\ plan' # {}
    /\ plannedAt' = GcNow
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pinVars, gpc, cand, settledBy, gt, readMiss>>

GcSweepStart ==
    /\ gpc = "idle"
    /\ plan # {}
    /\ GcNow >= plannedAt + Grace
    /\ cand' = plan \ LiveAt(GcNow, LeaseClock)
    /\ settledBy' = IF SettleClock >= Grace THEN SettleClock - Grace ELSE 0
    /\ gpc' = "sweep"
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pinVars, plan, plannedAt, gt, readMiss>>

GcDelete ==
    /\ gpc = "sweep"
    /\ \E f \in cand :
        /\ cand' = cand \ {f}
        /\ exists' = IF f \in exists /\ mtime[f] <= settledBy
                     THEN exists \ {f} ELSE exists
    /\ UNCHANGED <<now, head, named, ctime, mtime, used, writerVars, readerVars, pinVars, plan, plannedAt, gpc, settledBy, gt, readMiss>>

GcSweepEnd ==
    /\ gpc = "sweep"
    /\ cand = {}
    /\ plan' = {}
    /\ gpc' = "idle"
    /\ UNCHANGED <<now, storeVars, writerVars, readerVars, pinVars, plannedAt, cand, settledBy, gt, readMiss>>

Next ==
    \/ Tick \/ Upload \/ Commit
    \/ ReaderChoose \/ ReaderLease \/ ReaderRenew \/ ReaderRead
    \/ PinCheck \/ PinPut \/ PinProbe \/ PinVerify
    \/ GcProbe \/ GcPlan \/ GcSweepStart \/ GcDelete \/ GcSweepEnd

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ now \in 0..MaxTime
    /\ gt \in 0..MaxTime
    /\ head \in Txs
    /\ exists \subseteq Files
    /\ plan \subseteq Files
    /\ cand \subseteq Files
    /\ pins \subseteq Txs
    /\ rpc \in {"idle", "chosen", "reading"}
    /\ ppc \in {"idle", "checked", "put", "probed"}
    /\ gpc \in {"idle", "sweep"}

ClockNeverAhead == StoreClock => gt <= now

HeadIntact == named[head] \subseteq exists

RetainedIntact == \A t \in RetFloorAt(now)..head : named[t] \subseteq exists

PinnedIntact == \A p \in Acked : named[p] \subseteq exists

ProtectedReadsSafe == ~readMiss

=============================================================================
