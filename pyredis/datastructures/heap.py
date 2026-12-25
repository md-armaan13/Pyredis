class HeapItem:
    """An item in a heap."""

    def __init__(self, value, ref):
        self.value = value
        self.ref = ref


def heap_parent(index: int) -> int:
    return (index - 1) // 2


def heap_left_child(index: int) -> int:
    return 2 * index + 1


def heap_right_child(index: int) -> int:
    return 2 * index + 2

def heap_up(heap: list[HeapItem], index: int) -> None:
    item = heap[index]
    while index > 0:
        parent_index = heap_parent(index)
        parent = heap[parent_index]
        if item.value < parent.value:
            heap[index] = parent
            parent.ref.heap_idx = index
            index = parent_index
        else:
            break
    heap[index] = item
    item.ref.heap_idx = index

def heap_down(heap: list[HeapItem], index: int) -> None:
    item = heap[index]
    left_index = heap_left_child(index)
    while left_index < len(heap):
        minindex = index
        right_index = left_index + 1
        left = heap[left_index]
        min_item = item
        if left.value < item.value :
            minindex = left_index
            min_item = left
        if right_index < len(heap) and heap[right_index].value < min_item.value:
            minindex = right_index
        if minindex == index:
            break
        heap[index] = heap[minindex]
        heap[minindex].ref.heap_idx = index
        index = minindex
        left_index = heap_left_child(index)

    heap[index] = item
    item.ref.heap_idx = index

def heap_update(heap: list[HeapItem], index: int) -> None:

    if(index > 0 and heap[index].value < heap[heap_parent(index)].value):
        heap_up(heap, index)
    else:
        heap_down(heap, index)

def heap_insert(heap: list[HeapItem], item: HeapItem) -> None:
    heap.append(item)
    heap_up(heap, len(heap) - 1)

def heap_delete(heap: list[HeapItem], index: int) -> None:
    heap[index] = heap[-1]
    heap.pop()
    if index < len(heap):
        heap_update(heap, index)