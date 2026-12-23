INSERT INTO hires (hire_id, owner_session_id, project_id, name, persona_ref, created_at)
VALUES ('hire', 'owner', 'project', 'Legacy hire', 'persona:legacy', 1);
INSERT INTO hire_generations (generation_id, hire_id, generation, session_id, create_token, opened_at)
VALUES ('generation', 'hire', 0, 'session', 'token', 1);
UPDATE hires SET current_generation_id = 'generation', current_session_id = 'session' WHERE hire_id = 'hire';

INSERT INTO hire_commands (command_id, owner_session_id, project_id, hire_id, command_kind, idempotency_key, request_digest, created_at)
VALUES ('command', 'owner', 'project', 'hire', 'delegate', 'key', 'request', 2);
INSERT INTO hire_delegations (delegation_id, hire_id, generation_id, command_id, prompt_digest, session_id, outcome, created_at)
VALUES ('delegation', 'hire', 'generation', 'command', 'prompt', 'session', 'completed', 2);
INSERT INTO hire_evaluations (id, hire_id, delegation_id, outcome, created_at)
VALUES ('evaluation', 'hire', 'delegation', 'success', 3);

INSERT INTO persona_hire_ownership (hire_id, owner_session_id, project_id, canonical_subtree, created_at)
VALUES ('hire', 'owner', 'project', '/fixture', 1);
INSERT INTO persona_hire_material (hire_id, owner_session_id, project_id, canonical_subtree, persona_id,
    persona_revision, prompt_variant, prompt, skill_material, reference_manifest, model_provider_id,
    model_id, host_enforced_permissions, instruction_review_permissions, permission_catalog_version, created_at)
VALUES ('hire', 'owner', 'project', '/fixture', 'legacy', 'revision', 'base', 'hire prompt', '', '[]',
    'provider', 'model', '[]', '[]', 'v1', 1);
INSERT INTO persona_hire_reference (hire_id, path, content) VALUES ('hire', 'ref.md', 'hire reference');

INSERT INTO persona_seat_material (seat_id, persona_id, persona_revision, prompt_variant, prompt,
    skill_material, reference_manifest, created_at)
VALUES ('seat', 'worker', 'revision', 'base', 'seat prompt', '', '[]', 1);
INSERT INTO persona_seat_reference (seat_id, path, content) VALUES ('seat', 'ref.md', 'seat reference');
INSERT INTO persona_seat_invitation (invitation_id, seat_id, room_id, persona_id, request_id,
    request_digest, create_token, create_payload_json, permissions_json, status, invited_at, updated_at)
VALUES ('invitation', 'seat', 'room', 'worker', 'request', 'digest', 'create-token', '{}', '[]', 'dismissed', 1, 2);
INSERT INTO persona_seat_work (work_id, invitation_id, seat_id, kind, payload_json, available_at, created_at)
VALUES ('work', 'invitation', 'seat', 'evaluate', '{}', 2, 2);
INSERT INTO persona_seat_evaluation (evaluation_id, invitation_id, seat_id, persona_id, outcome, created_at)
VALUES ('evaluation', 'invitation', 'seat', 'worker', 'dismissed', 2);
