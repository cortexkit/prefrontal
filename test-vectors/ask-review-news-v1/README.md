# Ask review news

These are paired `ask.list_pending_for_user` and `ask.get` responses from the app handlers. They show an attached document before review, with the person's open note, after four Fonso replies and the note's resolution, after one desktop notice, after the asker replaces the document, and after the second notice, which tells of that change. Until that notice the row keeps the first one. The last two samples still link the review to the earlier attachment. A review entry without `artifact` is in `../ask-attachments-v1/read-review-ask.json`: a review that was filed with its question. Generated identifiers and clock times are marked in angle brackets.

Record with `UPDATE_ASK_REVIEW_NEWS_VECTORS=1 cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --bins -E 'test(ask_review_news_vectors_record_list_and_get)'`. Set `ASK_REVIEW_NEWS_VECTOR_OUTPUT` to write the sample files and checksum manifest elsewhere.
