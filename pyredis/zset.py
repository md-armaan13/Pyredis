from typing import Optional

from pyredis.avl import AVLNode, AVLTree


class ZNode(AVLNode):
    """One sorted-set member: a tree node that also holds a name and a score."""

    def __init__(self, name: bytes, score: float):
        super().__init__()  # depth, cnt, left, right, parent
        self.name = name
        self.score = score
    def __lt__(self, other: "ZNode") -> bool:
      return (self.score, self.name) < (other.score, other.name)


class ZSet:
    """A sorted set: members kept in (score, name) order and findable by name.

    tree holds the members in score order; index maps each name to its node.
    Both point at the same ZNode objects, so a member is never copied.
    """

    def __init__(self):
        self.tree = AVLTree()
        self.index: dict[bytes, ZNode] = {}

    def lookup(self, name: bytes) -> Optional[ZNode]:
        """Return the member's node, or None if it isn't in the set."""
        return self.index.get(name)

    def size(self) -> int:
        """Number of members."""
        return len(self.index)
