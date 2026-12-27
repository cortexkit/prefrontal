ALTER TABLE bus_reader_position ADD COLUMN rewind_after INTEGER CHECK (rewind_after >= 0);
