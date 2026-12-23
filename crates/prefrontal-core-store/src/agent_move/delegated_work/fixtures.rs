use crate::{AlfonsoCoreStore, CoreStoreError};

pub fn seed_open_work(store: &AlfonsoCoreStore, directory: &str) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|conn| {
        conn.execute_batch(
            "INSERT INTO agent(agent_id, name, tag, role, project_id, created_at_ms, updated_at_ms) VALUES
                ('agent_aaaaaaaa','Work owner','fixture','head','project_fixture',1,1),
                ('agent_bbbbbbbb','Other Alfonso','fixture','head','project_other',1,1);
             INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at) VALUES
                ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode','agent_aaaaaaaa','work-head',1,1),
                ('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','head',1,'opencode','agent_bbbbbbbb','other-head',1,1);
             INSERT INTO manager_task(background_task_id,parent_session_id,description,task_state,status_snapshot,time_created,time_updated,completed_at) VALUES
                ('bg_running','work-head','Update the parser','running','running',10,10,NULL),
                ('bg_delivered','work-head','Write the regression test','completed','completed',9,12,12);
             INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at) VALUES
                ('wi_delivered','task','Write the regression test','open','work-head',9,12);
             INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES
                ('exec_delivered','wi_delivered','bg_delivered',9);
             INSERT INTO manager_task_result(background_task_id,declaration_ordinal,snapshotted_at,source_session_id,result_text) VALUES
                ('bg_delivered',1,12,'worker-delivered','Added coverage');
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,question,asked_at,blocking) VALUES
                ('ask_worker','parent_session','worker-running','bg_running','work-head','Which format should I use?',11,1);
             INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms) VALUES
                ('sk_research','agent_aaaaaaaa','Find the format examples','running',13);
             INSERT INTO awaited_work_instance(module_id,instance) VALUES('indexer','fixture');
             INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms) VALUES
                ('indexer','refresh','head','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','Refresh the index','open','fixture',16);",
        )?;
        conn.execute(
            "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,
              resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES
                ('ct_review','verdict','primary','work-head',?1,'{\"prompt\":\"Review the change\"}','{}','classify',0,-1,14,14,?1,'project_fixture',0),
                ('ct_campaign','spec','primary','work-head',?1,'{\"prompt\":\"Plan the rollout\"}','{}','classify',0,-1,15,15,?1,'project_fixture',0)",
            [directory],
        )?;
        conn.execute(
            "INSERT INTO campaign(campaign_id,phase,round_cursor,created_at,updated_at)
             VALUES('ct_campaign','classify',-1,15,15)",
            [],
        )?;
        Ok(())
    })
}
