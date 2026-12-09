"""Fail closed for the standalone Pages/Reader handshake.

The effective deployment must authenticate which immutable artifact ID it
actually selected. The uploaded ID, deploy input name and successful deploy
job do not establish selection. The current workflow cannot supply that
binding before Reader writes; no input, env flag or operator dispatch waives it.
"""


PUBLICATION_MARKERS = frozenset({'pages_operator_run', 'pages_prepare_job',
                                 'pages_claim_sha256', 'pages_maintenance_sha256'})


def require_selected_artifact_contract():
    raise RuntimeError('standalone managed Web writes blocked: authenticated Pages selected-artifact ID unavailable')


def standalone_publication(report):
    """Incomplete operator metadata is not a legacy/Daily escape hatch."""
    return not PUBLICATION_MARKERS.isdisjoint(report)


def reject_standalone_publication(report):
    if not isinstance(report, dict) or standalone_publication(report):
        raise ValueError('legacy/Daily terminal path requires a non-standalone publication')
