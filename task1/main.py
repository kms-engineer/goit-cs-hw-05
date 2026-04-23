from __future__ import annotations

import argparse
import asyncio
import logging
import shutil
from pathlib import Path


LOGGER = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description=(
            "Read files from the source directory and copy them into "
            "subdirectories grouped by file extension."
        )
    )
    parser.add_argument("source", type=Path, help="Source directory to scan.")
    parser.add_argument("output", type=Path, help="Output directory for files.")
    parser.add_argument(
        "--workers",
        type=int,
        default=20,
        help="Maximum number of parallel copy operations.",
    )
    return parser.parse_args()


def configure_logging() -> None:
    """Configure application logging."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )


def normalize_extension(file_path: Path) -> str:
    """Return a normalized folder name based on file extension."""
    return file_path.suffix.lower().lstrip(".") or "no_extension"


def build_unique_destination(destination: Path) -> Path:
    """Prevent overwriting when files with the same name already exist."""
    if not destination.exists():
        return destination

    counter = 1
    while True:
        candidate = destination.with_name(
            f"{destination.stem}_{counter}{destination.suffix}"
        )
        if not candidate.exists():
            return candidate
        counter += 1


def copy_file_sync(file_path: Path, output_dir: Path) -> Path:
    """Copy a file into its extension-based target directory."""
    extension = normalize_extension(file_path)
    destination_dir = output_dir / extension
    destination_dir.mkdir(parents=True, exist_ok=True)

    destination_path = build_unique_destination(destination_dir / file_path.name)
    shutil.copy2(file_path, destination_path)
    return destination_path


async def copy_file(file_path: Path, output_dir: Path, semaphore: asyncio.Semaphore) -> None:
    """Copy a single file using a bounded amount of parallelism."""
    async with semaphore:
        try:
            destination_path = await asyncio.to_thread(
                copy_file_sync, file_path, output_dir
            )
            LOGGER.info("Copied %s -> %s", file_path, destination_path)
        except OSError:
            LOGGER.exception("Failed to copy file: %s", file_path)


async def read_folder(
    source_dir: Path,
    output_dir: Path,
    semaphore: asyncio.Semaphore,
) -> None:
    """Recursively scan the source directory and schedule copy tasks."""
    try:
        entries = await asyncio.to_thread(lambda: list(source_dir.iterdir()))
    except OSError:
        LOGGER.exception("Failed to read directory: %s", source_dir)
        return

    tasks: list[asyncio.Task[None]] = []
    for entry in entries:
        if entry.resolve() == output_dir.resolve():
            continue

        if entry.is_dir():
            tasks.append(asyncio.create_task(read_folder(entry, output_dir, semaphore)))
        elif entry.is_file():
            tasks.append(asyncio.create_task(copy_file(entry, output_dir, semaphore)))

    if tasks:
        await asyncio.gather(*tasks)


async def async_main() -> None:
    """Application entry point."""
    args = parse_args()
    source_dir = args.source.resolve()
    output_dir = args.output.resolve()

    if not source_dir.exists() or not source_dir.is_dir():
        raise NotADirectoryError(f"Source directory does not exist: {source_dir}")

    if args.workers < 1:
        raise ValueError("The --workers value must be greater than zero.")

    await asyncio.to_thread(output_dir.mkdir, parents=True, exist_ok=True)
    semaphore = asyncio.Semaphore(args.workers)
    await read_folder(source_dir, output_dir, semaphore)


def main() -> None:
    """Run the async application with logging and top-level error handling."""
    configure_logging()
    try:
        asyncio.run(async_main())
    except Exception:
        LOGGER.exception("Application failed")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
