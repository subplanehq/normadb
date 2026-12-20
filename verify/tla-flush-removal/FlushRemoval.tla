---------------------------- MODULE FlushRemoval ----------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Items, MaxId, MaxBuilds, MaxCrashes, Mutation

Mutations == {"none", "nocheck", "checkatwrite", "unlockedcheck",
              "nodiscard", "discardanyerror"}

ASSUME Mutation \in Mutations
ASSUME MaxId \in Nat /\ MaxId >= 1
ASSUME MaxBuilds \in Nat /\ MaxBuilds >= 1
ASSUME MaxCrashes \in Nat

Ids == 1..MaxId

VARIABLES
  erased, segs, next, pending,
  obj, content,
  fpc, out, snapErased, builds, crashes,
  segErased, discarded, abandoned, gaveUp

vars == <<erased, segs, next, pending, obj, content,
          fpc, out, snapErased, builds, crashes,
          segErased, discarded, abandoned, gaveUp>>

head == <<erased, segs, next, pending>>
ghost == <<segErased, discarded, abandoned, gaveUp>>

Pcs == {"reserve", "snap", "write", "commit", "put", "refused",
        "done", "failed"}

Built == Items \ snapErased

Removable(rows, erasedNow) == rows \cap erasedNow

RemovalHolds(rows, erasedNow) ==
  Removable(rows, erasedNow) = Removable(rows, snapErased)

ChecksAtCommit == Mutation \notin {"nocheck", "checkatwrite", "unlockedcheck"}

DiscardsOnError == Mutation = "discardanyerror"

Init ==
  /\ erased = {}
  /\ segs = {}
  /\ next = 1
  /\ pending = TRUE
  /\ obj = {}
  /\ content = [i \in Ids |-> {}]
  /\ fpc = "reserve"
  /\ out = 0
  /\ snapErased = {}
  /\ builds = 1
  /\ crashes = 0
  /\ segErased = [i \in Ids |-> {}]
  /\ discarded = {}
  /\ abandoned = {}
  /\ gaveUp = FALSE

Erase(i) ==
  /\ i \in Items \ erased
  /\ erased' = erased \cup {i}
  /\ UNCHANGED <<segs, next, pending, obj, content,
                 fpc, out, snapErased, builds, crashes, ghost>>

FReserve ==
  /\ fpc = "reserve"
  /\ pending
  /\ next <= MaxId
  /\ out' = next
  /\ next' = next + 1
  /\ fpc' = "snap"
  /\ UNCHANGED <<erased, segs, pending, obj, content,
                 snapErased, builds, crashes, ghost>>

FSnap ==
  /\ fpc = "snap"
  /\ pending
  /\ snapErased' = erased
  /\ fpc' = "write"
  /\ UNCHANGED <<head, obj, content, out, builds, crashes, ghost>>

FWrite ==
  /\ fpc = "write"
  /\ obj' = obj \cup {out}
  /\ content' = [content EXCEPT ![out] = Built]
  /\ fpc' = IF Mutation = "checkatwrite" /\ ~RemovalHolds(Built, erased)
              THEN "refused"
              ELSE "commit"
  /\ UNCHANGED <<head, out, snapErased, builds, crashes, ghost>>

CommitAllowed ==
  /\ pending
  /\ out \notin segs
  /\ out < next

Land ==
  /\ segs' = segs \cup {out}
  /\ pending' = FALSE
  /\ segErased' = [segErased EXCEPT ![out] = erased]

FLanded ==
  /\ Land
  /\ \/ /\ fpc' = "done"
        /\ obj' = obj
     \/ /\ fpc' = "failed"
        /\ obj' = IF DiscardsOnError THEN obj \ {out} ELSE obj
  /\ UNCHANGED <<erased, next, content, out, snapErased, builds, crashes,
                 discarded, abandoned, gaveUp>>

FCommit ==
  /\ fpc = "commit"
  /\ Mutation # "unlockedcheck"
  /\ CommitAllowed
  /\ IF ChecksAtCommit /\ ~RemovalHolds(content[out], erased)
       THEN /\ fpc' = "refused"
            /\ UNCHANGED <<head, obj, content, out, snapErased, builds,
                           crashes, ghost>>
       ELSE FLanded

FCheck ==
  /\ fpc = "commit"
  /\ Mutation = "unlockedcheck"
  /\ CommitAllowed
  /\ fpc' = IF RemovalHolds(content[out], erased) THEN "put" ELSE "refused"
  /\ UNCHANGED <<head, obj, content, out, snapErased, builds, crashes, ghost>>

FPut ==
  /\ fpc = "put"
  /\ CommitAllowed
  /\ FLanded

FCommitFails ==
  /\ fpc \in {"commit", "put"}
  /\ fpc' = "failed"
  /\ IF DiscardsOnError
       THEN /\ obj' = obj \ {out}
            /\ UNCHANGED abandoned
       ELSE /\ abandoned' = abandoned \cup {out}
            /\ UNCHANGED obj
  /\ UNCHANGED <<head, content, out, snapErased, builds, crashes,
                 segErased, discarded, gaveUp>>

FDiscard ==
  /\ fpc = "refused"
  /\ discarded' = discarded \cup {out}
  /\ IF Mutation = "nodiscard"
       THEN UNCHANGED <<obj, abandoned>>
       ELSE \/ /\ obj' = obj \ {out}
               /\ UNCHANGED abandoned
            \/ /\ abandoned' = abandoned \cup {out}
               /\ UNCHANGED obj
  /\ IF builds < MaxBuilds
       THEN /\ fpc' = "reserve"
            /\ builds' = builds + 1
            /\ UNCHANGED gaveUp
       ELSE /\ fpc' = "failed"
            /\ gaveUp' = TRUE
            /\ UNCHANGED builds
  /\ UNCHANGED <<head, content, out, snapErased, crashes, segErased>>

Crash ==
  /\ fpc \in {"snap", "write", "commit", "put", "refused"}
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ fpc' = "failed"
  /\ abandoned' = IF out \in obj \ segs THEN abandoned \cup {out} ELSE abandoned
  /\ UNCHANGED <<head, obj, content, out, snapErased, builds,
                 segErased, discarded, gaveUp>>

NextRound ==
  /\ fpc = "failed"
  /\ pending
  /\ fpc' = "reserve"
  /\ builds' = 1
  /\ UNCHANGED <<head, obj, content, out, snapErased, crashes, ghost>>

Next ==
  \/ \E i \in Items : Erase(i)
  \/ FReserve
  \/ FSnap
  \/ FWrite
  \/ FCommit
  \/ FCheck
  \/ FPut
  \/ FCommitFails
  \/ FDiscard
  \/ Crash
  \/ NextRound

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ erased \subseteq Items
  /\ segs \subseteq Ids
  /\ next \in 1..(MaxId + 1)
  /\ pending \in BOOLEAN
  /\ obj \subseteq Ids
  /\ content \in [Ids -> SUBSET Items]
  /\ fpc \in Pcs
  /\ out \in 0..MaxId
  /\ snapErased \subseteq Items
  /\ builds \in 1..MaxBuilds
  /\ crashes \in 0..MaxCrashes
  /\ segErased \in [Ids -> SUBSET Items]
  /\ discarded \subseteq Ids
  /\ abandoned \subseteq Ids
  /\ gaveUp \in BOOLEAN

NoErasedInCommittedSegment ==
  \A s \in segs : content[s] \cap segErased[s] = {}

AtMostOneFlushCommitted == Cardinality(segs) <= 1

RefusedOutputNeverReferenced == discarded \cap segs = {}

ReferencedOutputStored == segs \subseteq obj

NoSilentOrphan ==
  fpc \in {"reserve", "done", "failed"} => obj \ segs \subseteq abandoned

NoRefusal == discarded = {}

NoGiveUp == ~gaveUp

=============================================================================
