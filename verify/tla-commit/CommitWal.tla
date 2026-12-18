------------------------------ MODULE CommitWal ------------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Procs, Writes, ErasedItems, MaxTx, SharedWriterId, Mutation

Ops == {<<"w", b>> : b \in Writes} \cup {<<"e", b>> : b \in ErasedItems}

Mutations == {"none", "nofence", "noloadfence", "staleflush", "nobytecmp", "epochbytecmp"}

ASSUME Mutation \in Mutations
ASSUME SharedWriterId \in BOOLEAN
ASSUME ErasedItems \subseteq Writes

VARIABLES
  log, walf, segf,
  cst, ep, lastHead, shead, floor,
  pending, wpc, grp, wh, wid, lock,
  fpc, fent, fout, fh, fh1, fdata,
  ackTx

vars == <<log, walf, segf, cst, ep, lastHead, shead, floor,
          pending, wpc, grp, wh, wid, lock,
          fpc, fent, fout, fh, fh1, fdata, ackTx>>

Max(a, b) == IF a >= b THEN a ELSE b
Range(s) == {s[i] : i \in DOMAIN s}
WriterOf(p) == IF SharedWriterId THEN "w" ELSE p
HeadTx == Len(log)
Top == log[Len(log)]

Fp(m) == <<m.tx, m.epoch, m.writer, m.kind, m.wal, m.segs, m.batches, m.next>>

Genesis == [tx |-> 1, epoch |-> 1, writer |-> "creator", kind |-> "create",
            wal |-> <<>>, segs |-> {}, batches |-> {}, next |-> 1, prev |-> <<>>]

Succ(h, epoch, writer, kind) ==
  [tx |-> h.tx + 1, epoch |-> epoch, writer |-> writer, kind |-> kind,
   wal |-> h.wal, segs |-> h.segs, batches |-> {}, next |-> h.next, prev |-> Fp(h)]

WalItems(m) == UNION {walf[i].items : i \in Range(m.wal) \cap DOMAIN walf}
SegItems(m) == UNION {segf[s].items : s \in m.segs \cap DOMAIN segf}
WalErs(m) == UNION {walf[i].ers : i \in Range(m.wal) \cap DOMAIN walf}
SegErs(m) == UNION {segf[s].ers : s \in m.segs \cap DOMAIN segf}
Items(m) == WalItems(m) \cup SegItems(m)
Ers(m) == WalErs(m) \cup SegErs(m)
Visible(m) == Items(m) \ Ers(m)

GroupContent(g, tx) ==
  [items |-> {o[2] : o \in {x \in g : x[1] = "w"}},
   ers |-> {o[2] : o \in {x \in g : x[1] = "e"}},
   tx |-> tx]

IsPrefix(s, t) == Len(s) <= Len(t) /\ SubSeq(t, 1, Len(s)) = s

FencedByHead(p) == Mutation \notin {"nofence", "noloadfence"} /\ Top.epoch > ep[p]
StoreFences(p, base) == Mutation # "nofence" /\ ep[p] < base.epoch

ResetProc(p) ==
  /\ cst' = [cst EXCEPT ![p] = "none"]
  /\ ep' = [ep EXCEPT ![p] = 0]
  /\ lastHead' = [lastHead EXCEPT ![p] = 0]
  /\ shead' = [shead EXCEPT ![p] = 0]
  /\ floor' = [floor EXCEPT ![p] = 0]
  /\ pending' = [pending EXCEPT ![p] = {}]
  /\ wpc' = [wpc EXCEPT ![p] = "idle"]
  /\ grp' = [grp EXCEPT ![p] = {}]
  /\ wh' = [wh EXCEPT ![p] = 0]
  /\ wid' = [wid EXCEPT ![p] = 0]
  /\ lock' = [lock EXCEPT ![p] = "none"]
  /\ fpc' = [fpc EXCEPT ![p] = "idle"]
  /\ fent' = [fent EXCEPT ![p] = <<>>]
  /\ fout' = [fout EXCEPT ![p] = 0]
  /\ fh' = [fh EXCEPT ![p] = 0]
  /\ fh1' = [fh1 EXCEPT ![p] = 0]
  /\ fdata' = [fdata EXCEPT ![p] = [items |-> {}, ers |-> {}]]

Init ==
  /\ log = <<Genesis>>
  /\ walf = [i \in {} |-> 0]
  /\ segf = [i \in {} |-> 0]
  /\ cst = [p \in Procs |-> "none"]
  /\ ep = [p \in Procs |-> 0]
  /\ lastHead = [p \in Procs |-> 0]
  /\ shead = [p \in Procs |-> 0]
  /\ floor = [p \in Procs |-> 0]
  /\ pending = [p \in Procs |-> {}]
  /\ wpc = [p \in Procs |-> "idle"]
  /\ grp = [p \in Procs |-> {}]
  /\ wh = [p \in Procs |-> 0]
  /\ wid = [p \in Procs |-> 0]
  /\ lock = [p \in Procs |-> "none"]
  /\ fpc = [p \in Procs |-> "idle"]
  /\ fent = [p \in Procs |-> <<>>]
  /\ fout = [p \in Procs |-> 0]
  /\ fh = [p \in Procs |-> 0]
  /\ fh1 = [p \in Procs |-> 0]
  /\ fdata = [p \in Procs |-> [items |-> {}, ers |-> {}]]
  /\ ackTx = [o \in Ops |-> 0]

Crash(p) ==
  /\ cst[p] # "none" \/ pending[p] # {}
  /\ ResetProc(p)
  /\ UNCHANGED <<log, walf, segf, ackTx>>

StartRead(p) ==
  /\ cst[p] \in {"none", "fenced"}
  /\ wpc[p] = "idle" /\ fpc[p] = "idle" /\ lock[p] = "none"
  /\ cst' = [cst EXCEPT ![p] = "starting"]
  /\ shead' = [shead EXCEPT ![p] = HeadTx]
  /\ UNCHANGED <<log, walf, segf, ep, lastHead, floor, pending, wpc, grp, wh, wid,
                 lock, fpc, fent, fout, fh, fh1, fdata, ackTx>>

StartPut(p) ==
  LET h == log[shead[p]]
      rec == Succ(h, h.epoch + 1, WriterOf(p), "epoch")
      fresh == HeadTx = shead[p]
      own == ~fresh /\ Mutation = "epochbytecmp" /\ log[shead[p] + 1] = rec
  IN
  /\ cst[p] = "starting"
  /\ \/ /\ fresh \/ own
        /\ log' = IF fresh THEN Append(log, rec) ELSE log
        /\ cst' = [cst EXCEPT ![p] = "running"]
        /\ ep' = [ep EXCEPT ![p] = h.epoch + 1]
        /\ lastHead' = [lastHead EXCEPT ![p] = shead[p] + 1]
        /\ floor' = [floor EXCEPT ![p] = 0]
        /\ UNCHANGED shead
     \/ /\ fresh /\ Mutation # "epochbytecmp"
        /\ log' = Append(log, rec)
        /\ shead' = [shead EXCEPT ![p] = HeadTx + 1]
        /\ UNCHANGED <<cst, ep, lastHead, floor>>
     \/ /\ ~fresh /\ ~own
        /\ shead' = [shead EXCEPT ![p] = HeadTx]
        /\ UNCHANGED <<log, cst, ep, lastHead, floor>>
  /\ UNCHANGED <<walf, segf, pending, wpc, grp, wh, wid, lock, fpc, fent, fout,
                 fh, fh1, fdata, ackTx>>

Submit(o, p) ==
  /\ ackTx[o] = 0
  /\ cst[p] = "running"
  /\ o \notin pending[p] /\ o \notin grp[p]
  /\ pending' = [pending EXCEPT ![p] = @ \cup {o}]
  /\ UNCHANGED <<log, walf, segf, cst, ep, lastHead, shead, floor, wpc, grp, wh,
                 wid, lock, fpc, fent, fout, fh, fh1, fdata, ackTx>>

Found(p, lh) == {o \in pending[p] : \E t \in 1..lh : o \in log[t].batches}
FoundTx(o) == CHOOSE t \in 1..HeadTx : o \in log[t].batches

Fence(p) ==
  /\ cst' = [cst EXCEPT ![p] = "fenced"]
  /\ lastHead' = [lastHead EXCEPT ![p] = 0]

WBegin(p) ==
  /\ cst[p] = "running" /\ wpc[p] = "idle" /\ lock[p] = "none"
  /\ pending[p] # {}
  /\ pending' = [pending EXCEPT ![p] = {}]
  /\ IF lastHead[p] = 0 /\ FencedByHead(p)
       THEN /\ Fence(p)
            /\ UNCHANGED <<wpc, grp, wh, lock, ackTx>>
       ELSE
         LET lh == IF lastHead[p] = 0 THEN HeadTx ELSE lastHead[p]
             found == Found(p, lh)
             rest == pending[p] \ found
         IN
         /\ ackTx' = [o \in Ops |-> IF o \in found /\ ackTx[o] = 0 THEN FoundTx(o) ELSE ackTx[o]]
         /\ IF rest = {}
              THEN /\ lastHead' = [lastHead EXCEPT ![p] = lh]
                   /\ UNCHANGED <<cst, wpc, grp, wh, lock>>
              ELSE \E fast \in BOOLEAN :
                     IF fast
                       THEN /\ grp' = [grp EXCEPT ![p] = rest]
                            /\ wh' = [wh EXCEPT ![p] = lh]
                            /\ lastHead' = [lastHead EXCEPT ![p] = lh]
                            /\ wpc' = [wpc EXCEPT ![p] = "upload"]
                            /\ lock' = [lock EXCEPT ![p] = "w"]
                            /\ UNCHANGED cst
                       ELSE IF FencedByHead(p)
                              THEN /\ Fence(p)
                                   /\ UNCHANGED <<wpc, grp, wh, lock>>
                              ELSE /\ grp' = [grp EXCEPT ![p] = rest]
                                   /\ wh' = [wh EXCEPT ![p] = HeadTx]
                                   /\ lastHead' = [lastHead EXCEPT ![p] = HeadTx]
                                   /\ wpc' = [wpc EXCEPT ![p] = "upload"]
                                   /\ lock' = [lock EXCEPT ![p] = "w"]
                                   /\ UNCHANGED cst
  /\ UNCHANGED <<log, walf, segf, ep, shead, floor, wid, fpc, fent, fout, fh, fh1, fdata>>

WEnd(p) ==
  /\ grp' = [grp EXCEPT ![p] = {}]
  /\ wpc' = [wpc EXCEPT ![p] = "idle"]
  /\ lock' = [lock EXCEPT ![p] = "none"]

WReload(p) ==
  IF FencedByHead(p)
    THEN /\ Fence(p) /\ WEnd(p) /\ UNCHANGED wh
    ELSE /\ wh' = [wh EXCEPT ![p] = HeadTx]
         /\ lastHead' = [lastHead EXCEPT ![p] = HeadTx]
         /\ wpc' = [wpc EXCEPT ![p] = "upload"]
         /\ UNCHANGED <<cst, grp, lock>>

WUpload(p) ==
  LET h == log[wh[p]]
      id == Max(h.next, floor[p])
      c == GroupContent(grp[p], wh[p] + 1)
  IN
  /\ wpc[p] = "upload"
  /\ IF id \notin DOMAIN walf \/ walf[id] = c
       THEN /\ walf' = IF id \notin DOMAIN walf THEN walf @@ (id :> c) ELSE walf
            /\ wid' = [wid EXCEPT ![p] = id]
            /\ wpc' = [wpc EXCEPT ![p] = "put"]
            /\ UNCHANGED <<floor, cst, lastHead, grp, wh, lock>>
       ELSE /\ floor' = [floor EXCEPT ![p] = id + 1]
            /\ WReload(p)
            /\ UNCHANGED <<walf, wid>>
  /\ UNCHANGED <<log, segf, ep, shead, pending, fpc, fent, fout, fh, fh1, fdata, ackTx>>

WalRec(p) ==
  LET h == log[wh[p]]
  IN [Succ(h, ep[p], WriterOf(p), "wal") EXCEPT
        !.wal = Append(h.wal, wid[p]),
        !.batches = grp[p],
        !.next = wid[p] + 1]

WAck(p, tx) ==
  ackTx' = [o \in Ops |-> IF o \in grp[p] /\ ackTx[o] = 0 THEN tx ELSE ackTx[o]]

WPut(p) ==
  LET base == log[wh[p]]
      rec == WalRec(p)
      tx == wh[p] + 1
      absent == HeadTx = wh[p]
  IN
  /\ wpc[p] = "put"
  /\ floor' = [floor EXCEPT ![p] = Max(@, wid[p] + 1)]
  /\ IF StoreFences(p, base)
       THEN /\ Fence(p) /\ WEnd(p)
            /\ UNCHANGED <<log, wh, ackTx>>
       ELSE IF absent
         THEN \E outcome \in {"ok", "lost_response", "error_after_write"} :
                /\ log' = Append(log, rec)
                /\ IF outcome = "ok" \/ (outcome = "lost_response" /\ Mutation # "nobytecmp")
                     THEN /\ WAck(p, tx)
                          /\ lastHead' = [lastHead EXCEPT ![p] = tx]
                          /\ WEnd(p)
                          /\ UNCHANGED <<cst, wh>>
                     ELSE IF outcome = "error_after_write"
                       THEN /\ lastHead' = [lastHead EXCEPT ![p] = 0]
                            /\ WEnd(p)
                            /\ UNCHANGED <<cst, wh, ackTx>>
                       ELSE /\ wh' = [wh EXCEPT ![p] = tx]
                            /\ lastHead' = [lastHead EXCEPT ![p] = tx]
                            /\ wpc' = [wpc EXCEPT ![p] = "upload"]
                            /\ UNCHANGED <<cst, grp, lock, ackTx>>
         ELSE IF log[tx] = rec
           THEN /\ WAck(p, tx)
                /\ lastHead' = [lastHead EXCEPT ![p] = tx]
                /\ WEnd(p)
                /\ UNCHANGED <<log, cst, wh>>
           ELSE /\ WReload(p)
                /\ UNCHANGED <<log, ackTx>>
  /\ UNCHANGED <<walf, segf, ep, shead, pending, wid, fpc, fent, fout, fh, fh1, fdata>>

FIdle(p) ==
  /\ fpc' = [fpc EXCEPT ![p] = "idle"]
  /\ lock' = [lock EXCEPT ![p] = IF @ = "f" THEN "none" ELSE @]

FPlan(p) ==
  /\ cst[p] = "running" /\ fpc[p] = "idle"
  /\ Len(Top.wal) > 0
  /\ \E k \in 1..Len(Top.wal) :
       /\ fent' = [fent EXCEPT ![p] = SubSeq(Top.wal, 1, k)]
       /\ fpc' = [fpc EXCEPT ![p] = "reserve"]
  /\ UNCHANGED <<log, walf, segf, cst, ep, lastHead, shead, floor, pending, wpc,
                 grp, wh, wid, lock, fout, fh, fh1, fdata, ackTx>>

FReserve(p) ==
  /\ fpc[p] = "reserve" /\ lock[p] = "none"
  /\ IF FencedByHead(p)
       THEN /\ Fence(p)
            /\ FIdle(p)
            /\ UNCHANGED fh
       ELSE /\ lastHead' = [lastHead EXCEPT ![p] = HeadTx]
            /\ fh' = [fh EXCEPT ![p] = HeadTx]
            /\ fpc' = [fpc EXCEPT ![p] = "rput"]
            /\ lock' = [lock EXCEPT ![p] = "f"]
            /\ UNCHANGED cst
  /\ UNCHANGED <<log, walf, segf, ep, shead, floor, pending, wpc, grp, wh, wid,
                 fent, fout, fh1, fdata, ackTx>>

FLost(p) ==
  IF Top.epoch > ep[p]
    THEN /\ Fence(p) /\ FIdle(p)
    ELSE /\ FIdle(p) /\ UNCHANGED <<cst, lastHead>>

FReservePut(p) ==
  LET base == log[fh[p]]
      rec == [Succ(base, ep[p], WriterOf(p), "reserve") EXCEPT !.next = base.next + 1]
      tx == fh[p] + 1
  IN
  /\ fpc[p] = "rput"
  /\ IF StoreFences(p, base)
       THEN /\ Fence(p) /\ FIdle(p) /\ UNCHANGED <<log, fout>>
       ELSE IF HeadTx = fh[p] \/ log[tx] = rec
         THEN /\ log' = IF HeadTx = fh[p] THEN Append(log, rec) ELSE log
              /\ fout' = [fout EXCEPT ![p] = base.next]
              /\ lastHead' = [lastHead EXCEPT ![p] = tx]
              /\ fpc' = [fpc EXCEPT ![p] = "snap"]
              /\ lock' = [lock EXCEPT ![p] = "none"]
              /\ UNCHANGED cst
         ELSE /\ FLost(p) /\ UNCHANGED <<log, fout>>
  /\ UNCHANGED <<walf, segf, ep, shead, floor, pending, wpc, grp, wh, wid, fent,
                 fh, fh1, fdata, ackTx>>

FSnap(p) ==
  /\ fpc[p] = "snap" /\ lock[p] = "none"
  /\ IF FencedByHead(p)
       THEN /\ Fence(p) /\ FIdle(p) /\ UNCHANGED <<fh1, fdata>>
       ELSE IF ~IsPrefix(fent[p], Top.wal)
         THEN /\ FIdle(p) /\ UNCHANGED <<cst, lastHead, fh1, fdata>>
         ELSE /\ lastHead' = [lastHead EXCEPT ![p] = HeadTx]
              /\ fh1' = [fh1 EXCEPT ![p] = HeadTx]
              /\ fdata' = [fdata EXCEPT ![p] =
                   [items |-> (UNION {walf[i].items : i \in Range(fent[p])}) \ Ers(Top),
                    ers |-> UNION {walf[i].ers : i \in Range(fent[p])}]]
              /\ fpc' = [fpc EXCEPT ![p] = "write"]
              /\ UNCHANGED <<cst, lock>>
  /\ UNCHANGED <<log, walf, segf, ep, shead, floor, pending, wpc, grp, wh, wid,
                 fent, fout, fh, ackTx>>

FWrite(p) ==
  /\ fpc[p] = "write"
  /\ IF fout[p] \notin DOMAIN segf \/ segf[fout[p]] = fdata[p]
       THEN /\ segf' = IF fout[p] \notin DOMAIN segf THEN segf @@ (fout[p] :> fdata[p]) ELSE segf
            /\ fpc' = [fpc EXCEPT ![p] = "commit"]
            /\ UNCHANGED lock
       ELSE /\ FIdle(p) /\ UNCHANGED segf
  /\ UNCHANGED <<log, walf, cst, ep, lastHead, shead, floor, pending, wpc, grp, wh,
                 wid, fent, fout, fh, fh1, fdata, ackTx>>

FCommit(p) ==
  /\ fpc[p] = "commit" /\ lock[p] = "none"
  /\ IF FencedByHead(p)
       THEN /\ Fence(p) /\ FIdle(p) /\ UNCHANGED fh
       ELSE IF ~IsPrefix(fent[p], Top.wal)
                \/ fout[p] \in Top.segs \/ fout[p] \in Range(Top.wal)
                \/ fout[p] >= Top.next
         THEN /\ FIdle(p) /\ UNCHANGED <<cst, lastHead, fh>>
         ELSE /\ lastHead' = [lastHead EXCEPT ![p] = HeadTx]
              /\ fh' = [fh EXCEPT ![p] = HeadTx]
              /\ fpc' = [fpc EXCEPT ![p] = "cput"]
              /\ lock' = [lock EXCEPT ![p] = "f"]
              /\ UNCHANGED cst
  /\ UNCHANGED <<log, walf, segf, ep, shead, floor, pending, wpc, grp, wh, wid,
                 fent, fout, fh1, fdata, ackTx>>

FlushTail(p) ==
  LET src == IF Mutation = "staleflush" THEN log[fh1[p]] ELSE log[fh[p]]
  IN SubSeq(src.wal, Len(fent[p]) + 1, Len(src.wal))

FCommitPut(p) ==
  LET base == log[fh[p]]
      rec == [Succ(base, ep[p], WriterOf(p), "flush") EXCEPT
                !.wal = FlushTail(p),
                !.segs = base.segs \cup {fout[p]}]
      tx == fh[p] + 1
  IN
  /\ fpc[p] = "cput"
  /\ IF StoreFences(p, base)
       THEN /\ Fence(p) /\ FIdle(p) /\ UNCHANGED log
       ELSE IF HeadTx = fh[p] \/ log[tx] = rec
         THEN /\ log' = IF HeadTx = fh[p] THEN Append(log, rec) ELSE log
              /\ lastHead' = [lastHead EXCEPT ![p] = tx]
              /\ FIdle(p)
              /\ UNCHANGED cst
         ELSE /\ FLost(p) /\ UNCHANGED log
  /\ UNCHANGED <<walf, segf, ep, shead, floor, pending, wpc, grp, wh, wid, fent,
                 fout, fh, fh1, fdata, ackTx>>

Next ==
  \E p \in Procs :
    \/ Crash(p)
    \/ StartRead(p)
    \/ StartPut(p)
    \/ \E o \in Ops : Submit(o, p)
    \/ WBegin(p)
    \/ WUpload(p)
    \/ WPut(p)
    \/ FPlan(p)
    \/ FReserve(p)
    \/ FReservePut(p)
    \/ FSnap(p)
    \/ FWrite(p)
    \/ FCommit(p)
    \/ FCommitPut(p)

Spec == Init /\ [][Next]_vars

Bound == Len(log) <= MaxTx

Symm == Permutations(Procs)

SymmWrites == Permutations(Procs) \cup Permutations(Writes)

TypeOK ==
  /\ cst \in [Procs -> {"none", "starting", "running", "fenced"}]
  /\ wpc \in [Procs -> {"idle", "upload", "put"}]
  /\ fpc \in [Procs -> {"idle", "reserve", "rput", "snap", "write", "commit", "cput"}]
  /\ lock \in [Procs -> {"none", "w", "f"}]
  /\ \A p \in Procs : pending[p] \subseteq Ops /\ grp[p] \subseteq Ops
  /\ \A o \in Ops : ackTx[o] \in 0..Len(log)

LinearHistory ==
  \A t \in 1..Len(log) :
    /\ log[t].tx = t
    /\ t > 1 => log[t].prev = Fp(log[t - 1])

EpochMonotone ==
  \A t \in 2..Len(log) : log[t].epoch >= log[t - 1].epoch

StaleEpochNeverLands ==
  \A t \in 1..Len(log), u \in 1..Len(log) :
    (u < t /\ log[u].kind = "epoch") => log[t].epoch >= log[u].epoch

UniqueEpochOwner ==
  \A p, q \in Procs :
    (p # q /\ cst[p] = "running" /\ cst[q] = "running") => ep[p] # ep[q]

AtMostOneCommitPerBatch ==
  \A o \in Ops : Cardinality({t \in 1..Len(log) : o \in log[t].batches}) <= 1

AckedDurable ==
  \A o \in Ops :
    ackTx[o] # 0 =>
      \A t \in ackTx[o]..Len(log) :
        IF o[1] = "w"
          THEN o[2] \in Items(log[t]) \cup Ers(log[t])
          ELSE o[2] \in Ers(log[t])

NoResurrection ==
  \A t \in 2..Len(log) : Ers(log[t - 1]) \subseteq Ers(log[t])

NoFactLost ==
  \A t \in 2..Len(log) : Visible(log[t - 1]) \subseteq Visible(log[t]) \cup Ers(log[t])

FlushPreservesContent ==
  \A t \in 2..Len(log) :
    log[t].kind = "flush" =>
      /\ Visible(log[t]) = Visible(log[t - 1])
      /\ Ers(log[t]) = Ers(log[t - 1])

NoDanglingRefs ==
  \A t \in 1..Len(log) :
    /\ Range(log[t].wal) \subseteq DOMAIN walf
    /\ log[t].segs \subseteq DOMAIN segf
    /\ \A i \in Range(log[t].wal) : walf[i].tx <= t

IdsDisjoint ==
  \A t \in 1..Len(log) :
    /\ Range(log[t].wal) \cap log[t].segs = {}
    /\ \A i \in Range(log[t].wal) \cup log[t].segs : i < log[t].next
    /\ Len(log[t].wal) = Cardinality(Range(log[t].wal))

Immutable == [][\A t \in 1..Len(log) : log'[t] = log[t]]_vars
=============================================================================
