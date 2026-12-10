from spark.stream import checkpoint_location


def test_checkpoint_location_defaults_to_storage_root():
    assert checkpoint_location("s3a://il14", "silver/stop_delays_v1") == (
        "s3a://il14/checkpoints/silver/stop_delays_v1"
    )


def test_checkpoint_location_supports_an_authorized_base_uri():
    assert checkpoint_location(
        "s3a://il14",
        "silver/stop_delays_v1",
        "s3a://il14/silver/_checkpoints/",
    ) == "s3a://il14/silver/_checkpoints/silver/stop_delays_v1"
