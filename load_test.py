import subprocess
import sys
import tempfile
import time
from pathlib import Path


def run(rows):
    if rows < 2 or rows % 2:
        raise SystemExit("Нужно положительное чётное число строк")

    with tempfile.TemporaryDirectory() as workdir:
        csv = Path(workdir) / "RU_youtube_trending_data.csv"
        with csv.open("w", encoding="utf-8") as file:
            file.write("video_id,title,channelTitle,categoryId,trending_date,view_count,likes,comment_count,description\n")
            for i in range(rows):
                title, likes = ("Music", 30) if i % 2 else ("Urgent music", 10)
                file.write(f"{i},{title},Demo,10,2026-01-01,100,{likes},1,Sample\n")

        start = time.perf_counter()
        result = subprocess.run(
            [sys.executable, Path(__file__).resolve().with_name("main.py")],
            cwd=workdir, stdout=subprocess.PIPE, text=True, check=True,
        )
        elapsed = time.perf_counter() - start

    expected = (f"|2026-01|music|{20 * rows}|{100 * rows}|20.0|{rows}|{rows // 2}|"
                f"{5 * rows}|{50 * rows}|10.0|-10.0|0.5|")
    if expected not in result.stdout.replace(" ", "").splitlines():
        raise SystemExit(f"Неверный результат агрегации\n{result.stdout}")
    print(f"{rows} строк за {elapsed:.2f} с, {rows / elapsed:.0f} строк/с")


if __name__ == "__main__":
    run(int(sys.argv[1]) if len(sys.argv) > 1 else 100_000)
