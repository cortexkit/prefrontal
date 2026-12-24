-- What a person reads about the last failed start, for example which module
-- held it. It belongs to `last_error` and is empty when only the code is known.
ALTER TABLE catalog_hire_deferred_start ADD COLUMN last_error_detail TEXT;
