from airflow_pipelines import cli


def test_seed_orders(mocker, capsys):
    seed = mocker.patch("airflow_pipelines.orders.pipeline.seed_landing", return_value=["k1", "k2"])
    assert cli.main(["seed-orders", "--ds", "2026-12-08"]) == 0
    seed.assert_called_once_with("2026-12-08", "minio", "landing")
    assert capsys.readouterr().out.split() == ["k1", "k2"]


def test_seed_recipes_defaults_to_today(mocker, capsys):
    upload = mocker.patch("airflow_pipelines.recipes.pipeline.upload_recipes", return_value=["r"])
    assert cli.main(["seed-recipes"]) == 0
    ds, conn, bucket = upload.call_args.args
    assert (conn, bucket) == ("minio", "recipes")
    assert len(ds) == 10
    assert capsys.readouterr().out.strip() == "r"
