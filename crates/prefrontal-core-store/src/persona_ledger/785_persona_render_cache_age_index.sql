-- Built by the post-startup index worker, not during store open.
CREATE INDEX IF NOT EXISTS persona_render_cache_by_age
    ON persona_render_cache(created_at, source_revision_hash, context_hash);
