"""scripts/run_timings.py reads the key the way .env writes it."""
import importlib.util
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("run_timings", ROOT / "scripts" / "run_timings.py")
rt = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rt)


def test_key_from_env(tmp_path):
    env = tmp_path / ".env"
    for line, want in (('PLATFORM_API_KEYS=["k1","k2"]', "k1"), ("PLATFORM_API_KEYS='[\"k1\"]'", "k1"), ("PLATFORM_API_KEYS=k1,k2", "k1"), ('PLATFORM_API_KEYS="k1"', "k1")):
        env.write_text(f"X=1\n{line}\n", encoding="utf-8")
        assert rt.api_key(env) == want, line


def test_secs():
    assert rt.secs("2026-12-08T10:00:00Z", "2026-12-08T10:00:42.5Z") == 42.5
    assert rt.secs(None, "2026-12-08T10:00:00Z") is None
