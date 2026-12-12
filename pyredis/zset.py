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

    def add(self, name: bytes, score: float) -> bool:
        """Add a member to the set, or update its score if it's already there."""
        node = self.lookup(name)
        if node is None:
            node = ZNode(name, score)
            self.index[name] = node
            self.tree.insert(node)
            return True

        if node.score == score:
            return False
        self.tree.delete(node)
        node.score = score
        self.tree.insert(node)
        return False

    def remove(self, name: bytes) -> bool:
        """Remove a member from the set."""
        node = self.lookup(name)
        if node is None:
            return False

        del self.index[name]
        self.tree.delete(node)
        return True

    def rank(self, name: bytes) -> Optional[int]:
      node = self.lookup(name)
      if node is None:
          return None
      return self.tree.rank(node)