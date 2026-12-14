# Native AWS event support

`NativeIdentity` expresses the scoped identity used to correlate an event with a known execution. The caller must authenticate the source through its configured AWS boundary before matching an event.

Worker teams own parser and status semantics. The shared ingress package will add durable event dedupe, bounded buffering for early events, and polling/reconciliation. See [AWS-05](../../docs/work-packages.md).
