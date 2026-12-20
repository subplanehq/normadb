------------------------- MODULE MCNormadDeleteFenced -------------------------
EXTENDS NormadDeleteFenced

LiveC ==
    {c \in Committers :
        \/ task[c] # "none"
        \/ \E h \in Handles : hCom[h] = c
        \/ \E n \in Nodes : req[n].c = c}

SafetyView ==
    <<storeVars,
      reg, cur, nextH, hNode, hSlot, hCom,
      [h \in Handles |-> hStarted[h] \cap LiveC],
      hGhost,
      permitVars,
      nextC,
      [c \in Committers |-> IF c \in LiveC THEN cHandle[c] ELSE 0],
      cEpoch,
      [c \in Committers |-> IF c \in LiveC THEN cFence[c] ELSE "dead"],
      task, td, req,
      dpc,
      IF dpc \in {"has", "marked"} THEN dH ELSE 0,
      dTimer,
      IF dpc = "done" THEN 0 ELSE retries,
      createLock, delDone, lateWrites>>

=============================================================================
