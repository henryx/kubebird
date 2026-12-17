# Design notes

How Kubebird's controller works, step by step: what each step does, why it does it that way, the Firebird behaviour it relies on (and the images that behaviour was confirmed against), and the tests that cover it. `CLAUDE.md` keeps only the conventions and a summary; keep these files up to date with the code.

The reconcile flow is numbered; a reference such as "step 10" or "see 'Finalizer and deletion' below" names one of these sections, wherever it lives:

| Section | File |
| --- | --- |
| Overview (labels, selectors, backup gating) | [reconcile-flow.md](reconcile-flow.md) |
| 1. User Secrets | [reconcile-flow.md](reconcile-flow.md) |
| 2. Core resources | [reconcile-flow.md](reconcile-flow.md) |
| 3. SYSDBA password sync | [reconcile-flow.md](reconcile-flow.md) |
| 4. Database provisioning | [reconcile-flow.md](reconcile-flow.md) |
| 4a. Regular users and database owners | [reconcile-flow.md](reconcile-flow.md) |
| 5. Orphaned backup warnings | [reconcile-flow.md](reconcile-flow.md) |
| 6. Status fields | [reconcile-flow.md](reconcile-flow.md) |
| 6a. Firebird version label | [reconcile-flow.md](reconcile-flow.md) |
| 6b. spec.version changes (in-place upgrades) | [version-upgrades.md](version-upgrades.md) |
| 7. Finalizer and deletion | [reconcile-flow.md](reconcile-flow.md) |
| 8. Backup-and-release on deletion | [reconcile-flow.md](reconcile-flow.md) |
| 9. Scheduled backups (`spec.backup.retention`) | [scheduled-backups.md](scheduled-backups.md) |
| 10. S3 backup destination | [s3-backups.md](s3-backups.md) |
| 10a. Pod affinity (`spec.affinity`) | [reconcile-flow.md](reconcile-flow.md) |
| 11. Read-only replicas | [replication.md](replication.md) |
| Replication research and design log (Phase 0 findings, decisions, sections 1–7) | [replication-research.md](replication-research.md) |
| e2e and envtest coverage | [testing.md](testing.md) |
| Helm chart | [helm-chart.md](helm-chart.md) |
| Release and publishing | [release.md](release.md) |
