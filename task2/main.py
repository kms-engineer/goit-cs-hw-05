from __future__ import annotations

import argparse
import logging
import os
import re
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote, urlparse

import requests
from requests.exceptions import RequestException, SSLError


LOGGER = logging.getLogger(__name__)
WORD_PATTERN = re.compile(r"[A-Za-z']+")


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description=(
            "Download text from a URL, count word frequencies with a "
            "multithreaded MapReduce approach, and build a chart."
        )
    )
    parser.add_argument("url", help="URL address with plain text content.")
    parser.add_argument(
        "--top",
        type=int,
        default=10,
        help="Number of most frequent words to show on the chart.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Number of worker threads for the map step.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("task2/top_words.png"),
        help="Path to save the generated chart.",
    )
    return parser.parse_args()


def configure_logging() -> None:
    """Configure application logging."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    logging.getLogger("matplotlib").setLevel(logging.WARNING)
    logging.getLogger("fontTools").setLevel(logging.WARNING)


def fetch_text(url: str) -> str:
    """Download text content from the given URL."""
    parsed_url = urlparse(url)
    if parsed_url.scheme == "file":
        file_path = Path(unquote(parsed_url.path))
        return file_path.read_bytes().decode("utf-8", errors="replace")

    def read_url(verify: bool = True) -> str:
        response = requests.get(url, timeout=30, verify=verify)
        response.raise_for_status()
        response.encoding = response.encoding or "utf-8"
        return response.text

    try:
        return read_url()
    except SSLError:
        LOGGER.warning(
            "SSL certificate verification failed. Retrying without "
            "certificate verification for this download."
        )
        requests.packages.urllib3.disable_warnings()
        return read_url(verify=False)
    except RequestException as error:
        raise ConnectionError(f"Failed to download text from {url}") from error


def remove_punctuation(text: str) -> str:
    """Normalize text and remove punctuation before MapReduce processing."""
    return " ".join(WORD_PATTERN.findall(text.lower()))


def map_function(word: str) -> tuple[str, int]:
    """Map phase: transform one word into a key-value pair."""
    return word, 1


def shuffle_function(mapped_values: list[tuple[str, int]]) -> list[tuple[str, list[int]]]:
    """Shuffle phase: group mapped values by word."""
    shuffled: defaultdict[str, list[int]] = defaultdict(list)
    for key, value in mapped_values:
        shuffled[key].append(value)
    return list(shuffled.items())


def reduce_function(key_values: tuple[str, list[int]]) -> tuple[str, int]:
    """Reduce phase: sum all values for one word."""
    key, values = key_values
    return key, sum(values)


def map_reduce(text: str, workers: int) -> dict[str, int]:
    """Run the MapReduce pipeline with parallel map and reduce steps."""
    if workers < 1:
        raise ValueError("The --workers value must be greater than zero.")

    text = remove_punctuation(text)
    words = text.split()
    if not words:
        return {}

    worker_count = min(workers, len(words))

    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        mapped_values = list(executor.map(map_function, words))

    shuffled_values = shuffle_function(mapped_values)
    reduce_worker_count = min(workers, len(shuffled_values))

    with ThreadPoolExecutor(max_workers=reduce_worker_count) as executor:
        reduced_values = list(executor.map(reduce_function, shuffled_values))

    return dict(reduced_values)


def visualize_top_words(
    frequencies: dict[str, int],
    top_n: int,
    output_path: Path,
) -> None:
    """Build and save a bar chart for the most frequent words."""
    if top_n < 1:
        raise ValueError("The --top value must be greater than zero.")

    most_common = sorted(
        frequencies.items(),
        key=lambda item: item[1],
        reverse=True,
    )[:top_n]
    if not most_common:
        raise ValueError("No words found in the downloaded text.")

    words, counts = zip(*most_common)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    cache_dir = Path(".cache")
    matplotlib_dir = Path(".matplotlib")
    cache_dir.mkdir(parents=True, exist_ok=True)
    matplotlib_dir.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("XDG_CACHE_HOME", str(cache_dir.resolve()))
    os.environ.setdefault("MPLCONFIGDIR", str(matplotlib_dir.resolve()))

    import matplotlib

    matplotlib.use("Agg")

    import matplotlib.pyplot as plt

    plt.figure(figsize=(10, 6))
    plt.barh(words, counts, color="skyblue")
    plt.xlabel("Frequency")
    plt.ylabel("Words")
    plt.title(f"Top {top_n} Most Frequent Words")
    plt.gca().invert_yaxis()
    plt.tight_layout()
    plt.savefig(output_path, dpi=150)
    plt.close()


def main() -> None:
    """Download text, count words, and generate a chart."""
    configure_logging()
    try:
        args = parse_args()
        text = fetch_text(args.url)
        frequencies = map_reduce(text, args.workers)
        visualize_top_words(frequencies, args.top, args.output)
        LOGGER.info("Chart saved to %s", args.output.resolve())
    except Exception:
        LOGGER.exception("Application failed")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
