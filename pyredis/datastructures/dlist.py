class DNode:
    def __init__(self):
        self.prev = self
        self.next = self

class DList:
    def __init__(self):
        self.head = DNode()

    def is_empty(self) -> bool:
        """Return True if the list is empty."""
        return self.head.next is self.head

    def push_back(self, node: DNode) -> None:
        """Insert a node at the end of the list."""
        node.prev = self.head.prev
        node.next = self.head
        self.head.prev.next = node
        self.head.prev = node

    def detach(self, node) -> None:
        """Detach a node from the list."""
        node.prev.next = node.next
        node.next.prev = node.prev
        node.prev = node
        node.next = node


    def front(self) -> DNode | None:
        """Return the first node of the list."""
        if self.is_empty():
            return None
        else:
            return self.head.next
