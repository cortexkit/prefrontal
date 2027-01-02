# Chat Bots with a sender's role

Recorded from Chat Bots' real program, for the version that knows no accounts any more.

- `requests.json`: `chat.deliver` requests from the owner and from somebody they allowed, with a
  quote, and with a quote only.
- `operations.json`: the room operations and their replies. Every author and member is
  `{external, name}`, with `bot` and `self` where they apply, and never an account or a ref.
