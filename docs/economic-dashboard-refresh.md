> Copied from data-platform-lab at 41d96ff (docs/economic-dashboard-refresh.md).

# Central economic refresh pilot

The platform workflow now owns an explicit refresh execution option.
It checks out the reviewed dashboard commit
ce3b18eef6e90cbc460512a32703786cd87c2f48, validates clean tracked bytes,
and executes the existing release-aware ingestion code in a disposable
checkout with strict completeness. It packages the resulting verified
CSV and sidecar pairs and round-trips the immutable bundle locally.

- plan: offline baseline validation and local archive round trip.
- publish: baseline round trip followed by private R2 publication.
- refresh-plan: provider retrieval in disposable checkout and local
  round trip; does not write R2.
- refresh-publish: the same strict provider retrieval plus private
  R2 publication and independent read-back.

The manifest pin is in the workflow summary and artifact. The source
commit identifies the acquisition code and initial baseline, not a Git
commit containing the newly retrieved values. The object manifest binds
those exact new values and their sidecars. The refresh diagnostic artifact
retains provider decisions and revisions. No provider credentials are
passed to acquisition code. Cloud credentials are scoped to publication
and independent read-back steps.

This is a transitional ownership move, not yet independent ingestion:
the platform still executes reviewed code from the dashboard checkout.
Refresh operations now require an explicitly approved parent_manifest_sha256
from private R2. The reader retrieves and verifies the entire parent before
any provider request. The pinned checkout remains a minimum history floor.
The child manifest includes parentManifestSha256; publication verifies the
parent objects independently before accepting the child. No mutable latest
pointer is trusted. First publish the initial baseline, then select that
manifest hash for refresh-plan or refresh-publish. Review the resulting
child hash before using it as the next parent.
Do not enable scheduling or disable the dashboard refresh yet. First
prove a hosted round trip, import the reviewed pin in dashboard PR #42's
workflow, then establish platform-owned baseline selection and reconcile
canonical raw provider overlap. No Neon writes are performed.
