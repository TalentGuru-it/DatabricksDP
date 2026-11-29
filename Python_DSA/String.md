%md
\d	Digit\
\D	Non-digit\
\w	Word character\
\W	Non-word character\
\s	Whitespace\
\S	Non-whitespace\
.	Any character except newline by default\
^	Beginning\
$	End\
*	Zero or more\
+	One or more\
?	Zero or one\
[A-Z]	Uppercase letter\
[0-9]	ASCII digit\
{3}	Exactly three occurrences\
{2,5}	Two to five occurrences\

Important regex methods\
Method	Purpose\
re.match()	Match from beginning\
re.search()	Find first match anywhere\
re.fullmatch()	Match entire string\
re.findall()	Return all matches\
re.finditer()	Return iterator of matches\
re.sub()	Replace matches\
re.split()	Split using pattern\
re.compile()	Compile reusable pattern

Interview question	Expected concept
How do you standardize customer names?	strip(), casefold(), regex
How do you validate incoming records?	Regex, string validation
How do you parse millions of log records?	Generators, compiled regex
How do you efficiently combine thousands of strings?	join()
How do you extract partition dates from S3 paths?	Regex, splitting
How do you handle different character encodings?	Unicode, UTF-8, encode/decode
How do you mask sensitive data?	Regex substitution
Why avoid Python string UDFs in Spark when built-in functions exist?	Serialization overhead, query optimization

14. String coding patterns to remember

Reverse string	Slicing
Palindrome	Two pointers
Anagram	Hash map
Character frequency	Dictionary / Counter
Duplicate characters	Hash map
First non-repeating character	Hash map + traversal
Longest unique substring	Sliding window
Group anagrams	Hash map + sorted key
Pattern matching	Regex
String construction	Join