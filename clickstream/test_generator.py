import pytest

from generator import main


@pytest.mark.parametrize("args", [["--rate", "0"], ["--rate", "nan"], ["--rate", "inf"],
                                  ["--batch-seconds", "-1"], ["--batch-seconds", "nan"], ["--count", "0"]])
def test_rejects_bad_numbers(args, tmp_path):
    with pytest.raises(SystemExit):
        main(["--out", str(tmp_path), *args])


def test_writes_exact_count(tmp_path):
    main(["--out", str(tmp_path), "--count", "50"])
    assert sum(len(f.read_text().splitlines()) for f in tmp_path.iterdir()) == 50
