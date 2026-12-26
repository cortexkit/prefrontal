-- A receipt of an opened session used to hold the session as it was then, with
-- its title and folder, and kept them after the session was deleted. The
-- session's id is all that a repeated request needs. There is one small row per
-- opened session, so one statement does it.
UPDATE quick_session_requests
SET reply_json=json_object('Ok', json_object('id', json_extract(reply_json,'$.Ok.session.id')))
WHERE method='session.open' AND json_extract(reply_json,'$.Ok.session.id') IS NOT NULL;
