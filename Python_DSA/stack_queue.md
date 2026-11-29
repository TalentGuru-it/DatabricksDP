Python also provides thread-safe queues through the queue module.
Queue type	Implementation	Purpose
Stack	list	LIFO processing
Deque	collections.deque	Double-ended operations
FIFO Queue	queue.Queue	Multithreaded processing
LIFO Queue	queue.LifoQueue	Thread-safe stack
Priority Queue	queue.PriorityQueue	Priority-based processing
Simple Queue	queue.SimpleQueue	Unbounded FIFO
Async Queue	asyncio.Queue	Asynchronous tasks
\
In production, producers and consumers can run in separate threads.

A bounded queue provides backpressure by blocking producers when the queue is full, unless non-blocking operations or timeouts are configured.
12. Data Engineering architecture use cases
Scenario	Data structure
Undo or rollback history	Stack
Nested JSON traversal	Stack
Depth-first dependency traversal	Stack
Breadth-first traversal	Queue
Producer-consumer processing	Queue
File ingestion scheduling	Queue
Moving averages	Deque
Recent event tracking	Fixed-size deque
Priority-based job scheduling	Priority Queue
Streaming backpressure	Bounded Queue

Python Queue vs AWS SQS vs Kafka
Feature	Python Queue	AWS SQS	Kafka
Scope	In-process threads	Distributed	Distributed
Storage	Memory	Managed message storage	Persistent event log
Ordering	FIFO for Queue	FIFO queues support ordering per message group	Per partition
Replay	No built-in replay	Limited redelivery	Offset-based replay within retention
Use case	Local workers	Distributed task processing	Event streaming

Architecture-level interview question: Can you replace AWS SQS with a Python Queue?

No, not for distributed, durable message processing. A Python Queue is an in-process data structure, whereas SQS provides managed messaging across distributed services.
13. Coding patterns to remember
Coding problem	Pattern
Reverse string	Stack
Valid parentheses	Stack
Next greater element	Monotonic stack
Min Stack	Stack
Implement queue using two stacks	Stack
Moving average	Queue
Sliding window maximum	Monotonic deque
BFS	Queue
DFS	Stack
Producer-consumer	Thread-safe queue

14. Preparation checklist
0%

0/11 completed


[ ] LIFO and FIFO
[ ] Stack using list
[ ] Queue using deque
[ ] Deque methods
[ ] Time and space complexity
[ ] List vs deque
[ ] Valid parentheses
[ ] Moving average using queue
[ ] Sliding window maximum
[ ] Thread-safe queues
[ ] Data Engineering architecture use cases

15. Time complexity – Quick revision
Remember these four points rather than memorizing every method.
Complexity	Operations
O(1)	Push, pop, peek, enqueue, dequeue using deque
O(n)	Search, traversal, list.pop(0)
O(n) space	Stack or queue containing n elements
O(k) space	Fixed-size sliding window