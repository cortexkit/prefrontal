CREATE TABLE bus_reader_position (
    stream TEXT PRIMARY KEY NOT NULL CHECK (stream IN ('PEER', 'WAKE', 'EVENT')),
    ack_floor INTEGER NOT NULL CHECK (ack_floor >= 0)
);
