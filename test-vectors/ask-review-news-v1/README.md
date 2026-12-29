# Ask review news

These are paired `ask.list_pending_for_user` and `ask.get` responses from the app handlers. They show an attached document before review, with the person's open note, after four Fonso replies and the note's resolution, after one desktop notice, and after the asker replaces the document. The last sample still links the review to the earlier attachment. Generated identifiers and clock times are marked in angle brackets.

Record with `UPDATE_ASK_REVIEW_NEWS_VECTORS=1 cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --bins -E 'test(ask_review_news_vectors_record_list_and_get)'`. Set `ASK_REVIEW_NEWS_VECTOR_OUTPUT` to write the sample files and checksum manifest elsewhere.
