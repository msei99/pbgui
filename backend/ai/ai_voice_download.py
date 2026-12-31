"""Single-download process. Keep Hugging Face progress customization out of the API process."""
from contextlib import nullcontext
import sys
from time import monotonic


class Transfer:
    """Forward only numeric progress for the weight file, never repository URLs or tokens."""

    def __init__(self, total, initial):
        self.total = int(total)
        self.done = int(initial)
        self.last = None
        self.update(0)

    def update(self, delta):
        self.done = min(self.total, self.done + int(delta))
        now = monotonic()
        if self.last is None or now - self.last >= 0.2 or self.done == self.total:
            print("bytes", self.done, self.total, flush=True)
            self.last = now


def install_progress(file_download):
    # Hub 0.x snapshot_download's public tqdm_class counts files only. Xet and
    # HTTP both use this context for actual bytes. Older hubs can still download.
    original = getattr(file_download, "_get_progress_bar_context", None)
    if original is None:
        return

    def progress(*args, **kwargs):
        total = kwargs.get("total") or 0
        if total > 10_000_000 and kwargs.get("_tqdm_bar") is None:
            return nullcontext(Transfer(total, kwargs.get("initial") or 0))
        return original(*args, **kwargs)

    file_download._get_progress_bar_context = progress


if __name__ == "__main__":
    from faster_whisper import download_model
    from huggingface_hub import file_download

    install_progress(file_download)
    download_model(sys.argv[1])
