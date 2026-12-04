# ddos-stream-detection

Two-stage DDoS detection on flow streams (lightweight window filter → classifier, protected reference
of normal) on Kafka + Spark Structured Streaming, evaluated on CIC-DDoS2019. Final paper:
`paper/final/paper_final.pdf`. See `CLAUDE.md` for commands and `docs/` for design, decisions,
metrics, limitations and the experiment log.
