SELECT * FROM work WHERE ?2 IS NULL OR (sort_at,kind,id)<(?2,?3,?4)
ORDER BY sort_at DESC,kind DESC,id DESC LIMIT ?5;
