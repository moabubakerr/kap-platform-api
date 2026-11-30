"""s3-upload / s3-copy / s3-ls against a fake S3 client."""
from kap_platform import s3tool
from kap_platform.config import Settings


class FakeClient:
    def __init__(self):
        self.objects: dict[tuple[str, str], tuple[bytes, str]] = {}
        self.buckets = {"platform-exports"}

    def head_bucket(self, Bucket):
        if Bucket not in self.buckets:
            from botocore.exceptions import ClientError

            raise ClientError({"Error": {"Code": "404"}}, "HeadBucket")

    def create_bucket(self, Bucket):
        self.buckets.add(Bucket)

    def upload_fileobj(self, f, bucket, key, ExtraArgs=None):
        self.objects[(bucket, key)] = (f.read(), (ExtraArgs or {}).get("ContentType"))

    def copy_object(self, Bucket, Key, CopySource):
        self.objects[(Bucket, Key)] = self.objects[(CopySource["Bucket"], CopySource["Key"])]

    def get_paginator(self, _):
        client = self

        class P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k, "Size": len(v[0]), "ETag": '"x"'} for (b, k), v in sorted(client.objects.items()) if b == Bucket and k.startswith(Prefix)]}

        return P()


def test_upload_copy_list(tmp_path, monkeypatch, capsys):
    fake = FakeClient()
    monkeypatch.setattr(s3tool.S3Store, "_c", lambda self: fake)
    settings = Settings(tenants_file="none.yaml", s3_access_key="a", s3_secret_key="b")
    (tmp_path / "articles" / "a-1").mkdir(parents=True)
    (tmp_path / "articles" / "a-1" / "article.docx").write_bytes(b"doc")
    (tmp_path / "articles" / "registry.csv").write_text("x")
    assert s3tool.upload(settings, str(tmp_path / "articles"), "askai-poc", "articles/") == 2
    assert "askai-poc" in fake.buckets  # created
    assert fake.objects[("askai-poc", "articles/a-1/article.docx")][1].startswith("application/vnd.openxmlformats")
    assert fake.objects[("askai-poc", "articles/registry.csv")][1] == "text/csv; charset=utf-8"

    fake.objects[("platform-exports", "t1/askai_indicators/registry.csv")] = (b"r", "text/csv")
    fake.objects[("platform-exports", "t1/askai_indicators/observations.csv")] = (b"o", "text/csv")
    assert s3tool.copy(settings, "platform-exports", "t1/askai_indicators/", "askai-poc", "indicators") == 2
    assert ("askai-poc", "indicators/registry.csv") in fake.objects and ("askai-poc", "indicators/observations.csv") in fake.objects
    assert s3tool.ls(settings, "askai-poc", "indicators/") == 2
    assert "indicators/registry.csv" in capsys.readouterr().out
