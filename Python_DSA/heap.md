Python implements a heap using a list.
Method	Purpose	Time
heapify()	Convert list into heap	O(n)
heappush()	Insert element	O(log n)
heappop()	Remove smallest element	O(log n)
heap[0]	Peek smallest element	O(1)
heappushpop()	Push and then pop	O(log n)
heapreplace()	Pop and then push	O(log n)
nlargest(k, data)	Find K largest elements	O(n log k)*
nsmallest(k, data)	Find K smallest elements	O(n log k)*
merge()	Merge sorted iterables	O(n log k)**