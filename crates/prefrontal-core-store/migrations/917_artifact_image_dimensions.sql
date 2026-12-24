ALTER TABLE artifact ADD COLUMN image_width INTEGER;
ALTER TABLE artifact ADD COLUMN image_height INTEGER CHECK (
    (image_width IS NULL AND image_height IS NULL)
    OR (image_width IS NOT NULL AND image_height IS NOT NULL
        AND image_width > 0 AND image_height > 0 AND kind = 'file' AND sealed = 1)
);
