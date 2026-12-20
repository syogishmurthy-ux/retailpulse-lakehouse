import os

from retailpulse.cli import write_batches


def test_cli_writes_one_file_per_entity_per_batch(tmp_path):
    rows_written = write_batches(batch_count=3, output_folder=str(tmp_path))
    assert len(os.listdir(tmp_path / "sales_events")) == 3
    assert len(os.listdir(tmp_path / "stores")) == 1
    assert rows_written["stores"] == 25
