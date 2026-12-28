"""Keep existing Cluster Sync SSH restrictions when the launcher moves."""

from pathlib import Path


def upgrade(root: Path) -> None:
    """Only migrate existing peer commands owned by this installation."""
    if not (root / "data/cluster").is_dir():
        return
    keys = Path.home() / ".ssh/authorized_keys"
    if not keys.is_file():
        return
    from master.cluster_ssh_keys import migrate_cluster_commands
    migrate_cluster_commands(root, keys)
