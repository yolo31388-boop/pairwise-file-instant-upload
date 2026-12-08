import pytest
import fullstack.instantup as mod

CASES = [
    ("ifu_chunk_hash", (1,)),
    ("ifu_refcount", (1,)),
    ("ifu_full_verify", (1,)),
    ("ifu_offset_resume", (1,)),
    ("ifu_ref_release", (1,)),
    ("ifu_version_conflict", (1,)),
    ("load_instantup", (1,)),
    ("build_instantup", (1,)),
    ("render_instantup", (1,)),
    ("validate_instantup", (1,)),
    ("metrics_instantup", (1,)),
    ("audit_instantup", (1,)),
    ("fallback_instantup", (1,)),
    ("determinism_instantup", (1,)),
    ("replay_instantup", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
