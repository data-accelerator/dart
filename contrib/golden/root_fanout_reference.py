#!/usr/bin/env python3
"""Build a breadth-first tree with a FIFO queue, independently of Go's index formulas."""
import json
from collections import deque


def tree(n, k, root_k):
    parents = [-1] * n
    children = [[] for _ in range(n)]

    pending = deque([0])
    child = 1
    while child < n:
        parent = pending.popleft()
        for _ in range(root_k if parent == 0 else k):
            if child == n:
                break
            parents[child] = parent
            children[parent].append(child)
            pending.append(child)
            child += 1

    depths = [0] * n
    for node in range(1, n):
        depths[node] = depths[parents[node]] + 1
    return dict(n=n, k=k, root_k=root_k, parents=parents,
                children=children, depths=depths)


CASES = [(1, 2, 1), (2, 4, 1), (8, 2, 1), (8, 2, 2), (12, 2, 3),
         (16, 4, 1), (11, 1, 3), (5, 2, 8), (9, 8, 2), (8, 1, 1),
         (7, 2, 2), (12, 2, 1), (8, 2, 3)]
print(json.dumps([tree(*case) for case in CASES], indent=2))
