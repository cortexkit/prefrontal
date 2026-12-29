use super::*;
use crate::agent_move::chat_switches::tests::{computer, first_computer, FIRST_CUT};
use crate::agent_move::FORMAT_V4;

const PROJECT: &str = "UPDATE agent_identity_replica_agent SET role='head' WHERE agent_id='head';";
const WORKSPACE: &str = "UPDATE agent_identity_replica_agent
    SET role='workspace_head',project_id=NULL,workspace_id='workspace' WHERE agent_id='head';";

#[test]
fn a_purpose_the_package_leaves_out_does_not_come_back_from_the_old_row() {
    let gone: [Option<String>; 2] = [None, Some("Its own".into())];
    let kept: [Option<String>; 2] = [Some("Old".into()), Some("Its own".into())];
    for (identity, format, unknown) in [
        // A format 3 source from before purposes travelled can't say anything
        // about them. It is the one that doesn't mention rooms either.
        (PROJECT, FORMAT_V3, &kept),
        (WORKSPACE, FORMAT_V4, &gone),
    ] {
        // The version that leaves a cleared purpose out writes the same package as
        // this one does for a Fonso that never had a purpose.
        let source = first_computer();
        source.sql(identity);
        let (mut header, frames) = source.export(FIRST_CUT);
        header.format = format.into();
        assert!(!header.counts.contains_key("agent_purpose"));

        let arrives = |header: &MoveHeader| {
            let home = computer("b");
            home.sql(identity);
            home.sql(
                "INSERT INTO agent_purpose(agent_id,purpose) VALUES('head','Old'),('other','Its own');",
            );
            home.receive(&(header.clone(), frames.clone()), "/home");
            ["head", "other"].map(|agent| home.store.agent_hire_metadata(agent).unwrap().purpose)
        };
        assert_eq!(arrives(&header), gone, "{format}");
        header.rooms_told = None;
        assert_eq!(&arrives(&header), unknown, "{format}");
    }
}
