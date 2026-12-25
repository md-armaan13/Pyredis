from typing import Optional


class AVLNode:
    """A node in an AVL tree."""

    def __init__(self):
        self.depth = 1
        self.cnt = 1
        self.left: Optional["AVLNode"] = None
        self.right: Optional["AVLNode"] = None
        self.parent: Optional["AVLNode"] = None


class AVLTree:
    """An AVL tree."""

    def __init__(self):
        self.root: Optional[AVLNode] = None

    def get_depth(self, node: Optional[AVLNode]) -> int:
        return node.depth if node else 0

    def get_balance(self, node: Optional[AVLNode]) -> int:
        return self.get_depth(node.left) - self.get_depth(node.right)

    def get_cnt(self, node: Optional[AVLNode]) -> int:
        return node.cnt if node else 0

    def _update_depth(self, node: AVLNode) -> None:
        node.depth = max(self.get_depth(node.left), self.get_depth(node.right)) + 1

    def _update_cnt(self, node: AVLNode) -> None:
        node.cnt = self.get_cnt(node.left) + self.get_cnt(node.right) + 1

    def _rotate_left(self, node: AVLNode) -> AVLNode:
        """Rotate left, updating depths and counts."""
        if not node or not node.right:
            return node
        right = node.right
        node.right = right.left
        if right.left:
            right.left.parent = node
        right.parent = node.parent
        if node.parent:
            if node.parent.left is node:
                node.parent.left = right
            else:
                node.parent.right = right
        else:
            self.root = right

        right.left = node
        node.parent = right
        self._update_depth(node)
        self._update_depth(right)
        self._update_cnt(node)
        self._update_cnt(right)

        return right

    def _rotate_right(self, node: AVLNode) -> AVLNode:
        """Rotate right, updating depths and counts."""
        if not node or not node.left:
            return node
        left = node.left
        node.left = left.right
        if left.right:
            left.right.parent = node
        left.parent = node.parent
        if node.parent:
            if node.parent.left is node:
                node.parent.left = left
            else:
                node.parent.right = left
        else:
            self.root = left

        left.right = node
        node.parent = left
        self._update_depth(node)
        self._update_depth(left)
        self._update_cnt(node)
        self._update_cnt(left)

        return left

    def rebalance(self, node: AVLNode) -> AVLNode:
        """Rebalance the tree, starting at node."""
        if not node:
            return node
        self._update_depth(node)
        self._update_cnt(node)
        balance = self.get_balance(node)
        if balance > 1:
            if self.get_balance(node.left) < 0:
                self._rotate_left(node.left)
            return self._rotate_right(node)
        elif balance < -1:
            if self.get_balance(node.right) > 0:
                self._rotate_right(node.right)
            return self._rotate_left(node)
        return node
    def _get_successor(self, node: AVLNode) -> AVLNode:
        """Get the successor of a node."""
        if not node:
            return node

        if not node.right:
            return node

        node = node.right
        while node.left:
            node = node.left
        return node

    def insert(self, node: AVLNode) -> None:
        """Insert a node into the tree, rebalancing as needed."""
        if not self.root:
            self.root = node
            return
        cur = self.root
        while True:
            if node < cur:
                if not cur.left:
                    cur.left = node
                    node.parent = cur
                    break
                cur = cur.left
            else:
                if not cur.right:
                    cur.right = node
                    node.parent = cur
                    break
                cur = cur.right
        while node:
            node = self.rebalance(node.parent)

    def delete(self, node: AVLNode) -> None:
        """Delete a node from the tree, rebalancing as needed."""
        if not node:
            return
        if not node.left and not node.right:
            if node.parent:
                if node.parent.left is node:
                    node.parent.left = None
                else:
                    node.parent.right = None
            else:
                self.root = None
        elif not node.right:
            if node.parent:
                if node.parent.left is node:
                    node.parent.left = node.left
                else:
                    node.parent.right = node.left
            else:
                self.root = node.left
            node.left.parent = node.parent

        elif not node.left:
            if node.parent:
                if node.parent.left is node:
                    node.parent.left = node.right
                else:
                    node.parent.right = node.right
            else:
                self.root = node.right
            node.right.parent = node.parent

        else:
            successor = self._get_successor(node)
            self.delete(successor)
            successor.left = node.left
            successor.right = node.right
            successor.parent = node.parent
            successor.depth = node.depth
            successor.cnt = node.cnt
            if successor.left:
                successor.left.parent = successor
            if successor.right:
                successor.right.parent = successor
            if node.parent:
                if node.parent.left is node:
                    node.parent.left = successor
                else:
                    node.parent.right = successor
            else:
                self.root = successor
            self._reset(node)
            return

        cur = node
        while cur:
            cur = self.rebalance(cur.parent)
        self._reset(node)

    def _reset(self, node: AVLNode) -> None:
        """Clear a removed node's links so it can be inserted again."""
        node.left = node.right = node.parent = None
        node.depth = node.cnt = 1


    def rank(self, node: AVLNode) -> int:
        """Get the rank of a node."""
        if not node:
            return 0
        rank = self.get_cnt(node.left)
        while node.parent:
            if node is node.parent.right:
                rank += self.get_cnt(node.parent.left) + 1
            node = node.parent
        return rank

    def select(self, rank: int) -> Optional[AVLNode]:
        """Select a node by rank."""
        if not self.root:
            return None
        if rank < 0:
            return None
        node = self.root
        while node:
            left_cnt = self.get_cnt(node.left)
            if rank < left_cnt:
                node = node.left
            elif rank > left_cnt:
                rank -= left_cnt + 1
                node = node.right
            else:
                return node
        return None