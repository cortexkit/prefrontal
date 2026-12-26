# Delivery after a chat repair

Model Runner's private 0.4.292 branch (`324c8e2d4`). The end of a synthetic chat's log is
damaged while a message is in the queue. The repair cannot prove whether the message was
delivered. It must not be sent again automatically.

The recorded answers to `session.send_status` and a repeat of `session.send` name the same
submission, with `state: "finished"` and `delivered: {"as": "unknown"}`. `run.status` returns
`state: "unknown"`. Do not show the submission as safely undelivered.

Source: `broca-module`, `a_message_that_waited_in_a_damaged_chat_is_of_unknown_delivery`.
The test calls the handlers, serializes the results with the reply wrapper, and checks that
reopening the repaired chat gives the same answers without starting another run. These are
not network captures.
