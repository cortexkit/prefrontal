## Reply

Exactly one JSON object and nothing else, no code fences:

{"flags":[{"path":"<path at the tip>","line":<line number at the tip>,"quote":"<exact text from that line>","reason":"<what an outside reader is missing>","suggestion":"<a rewrite, or empty>"}],"notes":["<what the caller must know>"]}

- `flags` holds only the comments that fail the standard. A clear comment gets no entry. An empty list means every comment you read is clear.
- `quote` is copied exactly from one line of a target, without comment markers. For `/// Reuses the cached result` followed by `/// until it expires.`, quote `Reuses the cached result` at the first line's number. Take the line that holds the words you stumble over. The reason may discuss the whole block.
- `reason` says what the outside reader is missing: the hidden reference, the unexplained term, the missing referent. Every word that it puts in quotation marks stands in the target exactly like that. Look it up there before you answer; if it isn't there, there is no flag.
- `suggestion` is new text that repairs what `reason` names. It never repeats the comment as it stands, and it restates only facts from the comment or the code you read. It keeps who does what: it never gives an action to somebody else, and never turns a statement into an instruction. If a fix needs a fact you do not have, leave it empty and say in `reason` what is missing.
- `notes` carries anything the caller must know about these files, such as missing context.

Answer once. Each flag is checked against that file's captured targets, and flags not anchored there are dropped.
