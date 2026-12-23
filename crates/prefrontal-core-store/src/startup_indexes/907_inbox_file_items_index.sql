-- A few hundred of a million inbox items name files. Moving or archiving a
-- Fonso must find all of them inside its write transaction to know which files
-- are still used, and would otherwise read the whole inbox there.
CREATE INDEX IF NOT EXISTS inbox_item_files_idx ON inbox_item(item_id)
    WHERE json_type(source_json,'$.file_parts')='array';
