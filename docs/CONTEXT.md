# CONTEXT — what the paper commits to (summary of `paper/entrega2/paper_ddos.tex`)

**Title.** Early and Adaptive DDoS Attack Detection in High-Volume Network Flows Using Distributed
Stream Processing and Machine Learning. Authors: Mateo Solari López, Isidora Bravo Ortiz, Luis Trigueros
Espada (UDP). Entrega 2 (state of the art) is graded; the final deliverable is the complete paper
(Intro, related work, design, evaluation, conclusions). Only the document is graded.

**Professor feedback (must be addressed).** Control generalizations not supported (or only partially
supported) by evidence; add a short description of the literature-selection method.

## Problem (Sec. II)
- Stream S of flow records (x_i, t_i) from CICFlowMeter-V3 at rate λ(t). Labels y_i only offline,
  **never on the online path**. A decision at time t uses only records with t_i ≤ t.
- Outputs: an alarm at τ ≥ t_a (attack interval [t_a, t_e]) and a label ŷ_i per record.
- Objective (eq. 1): min (D, FPR, 1−R) s.t. μ ≥ λ(t) ∀t, M ≤ M_max. D = τ − t_a. C = cost per record
  (CPU time). Lower C ⇒ higher attainable μ. **Weakness to fix:** C is not in eq. (1); make it explicit.
- Difficulties: peak load at the worst moment; moving normal; contaminated normal (longer attack ⇒
  bigger share of the reference).
- Scope: volumetric DDoS via flow records; no payloads, no app-layer, no mitigation. Recorded traffic
  replayed chronologically stands in for a live stream.
- RQ1: trade-off quality (R, FPR, D) vs cost C; how far can C drop before quality degrades?
- RQ2: how do μ, D, M scale as λ(t) grows?
- RQ3: reliability of a reference of normal built from recent traffic when an attack is part of it;
  dependence on attack duration.

## Dataset (Sec. III) — CIC-DDoS2019
- Training day 01-12: 12 types (8 DrDoS reflection: DNS, LDAP, MSSQL, NetBIOS, NTP, SNMP, SSDP, UDP;
  SYN, TFTP, UDPLag; WebDDoS negligible). Testing day 03-11: 7 types, one (PortMap) unseen.
- Paper figures (to verify in Phase 1): 01-12 ≈ 50,063,112 flows, 56,863 benign (0.11%),
  50,006,249 attack; Table I file sizes (KB), total 2,327,678 KB.
- Most attacks 4–24 min; TFTP ≈ 3 h 40 min (01-12), SYN ≈ 6 h (03-11).
- Rows: identifiers (Flow ID, IPs, ports, protocol, timestamp), >80 features, label. NaN/inf,
  constant columns, ≈900 attack flows per benign flow.

## Related work (Sec. IV) — 14 works (13 discussed + Ring survey)
Statistical (Ganguly); flow classifiers (Sharafaldin, Awan); streaming (Zhou, Yahyaoui, KS-DDoS/Patil,
Ahmad); two-stage (Idhammad, Banitalebi Dehkordi, DeepDDoS/Shi, Pandey & Mishra); normal modeling
(Sommer & Paxson, Cretu). Consulted but excluded (refs/04): LUCID, Gumaste, SSK-DDoS.
Pandey inverts the hand-off: windows with extreme entropy are declared attack directly; only
what looks legitimate goes to the tree.

## Gaps (Sec. V)
1. Loss from analyzing less never measured; direction of hand-off matters (Pandey's saving exists only
   because 99.9% of CIC-DDoS2019 is attack).
2. Two-stage detection never measured on a distributed system as load grows.
3. Reference of normal not protected against the attack itself (TFTP 3h40 on training day; SYN ≈6h on
   test day).

## Mandatory evaluation practices
1. D from the first attack record. 2. Report false positives. 3. Raise load until the system falls
behind, fixed declared hardware. 4. No addresses/ports as features. 5. Train on one day, test on the other.

## Solution direction (Sec. VI) — three principles
1. Lightweight filter **ahead of** the classifier sends it **only suspicious** traffic (RQ1).
2. Distributed streaming Kafka + Spark (RQ2).
3. Protected reference of normal: what is judged attack does not enter it (Cretu) (RQ3).

## Decisions already taken (respect them)
- Accuracy is not the open question; its **cost** is. ~100% accuracy ⇒ suspect leakage first.
- RQ1 answered with a **curve** (quality vs fraction sent to classifier and vs C), from
  "classifier on everything" to "filter only".
- The protected reference has its own risk (freezing after a false alarm); measure it.
