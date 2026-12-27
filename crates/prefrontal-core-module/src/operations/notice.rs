use super::*;

pub(super) static NOTICE_LIST: Row = Row {
    shown: Some(Shown::new("List notices", Group::Notices, 1)),
    paired: Paired::AppAndPhone(49),
    ..query("notice.list")
};

pub(super) static NOTICE_READ: Row = Row {
    shown: Some(Shown::new("Read a notice", Group::Notices, 3)),
    paired: Paired::AppAndPhone(51),
    ..mutate("notice.read")
};

pub(super) static NOTICE_DISMISS: Row = Row {
    shown: Some(Shown::new("Dismiss a notice", Group::Notices, 0)),
    paired: Paired::AppAndPhone(48),
    ..mutate("notice.dismiss")
};

pub(super) static NOTICE_MUTE: Row = Row {
    shown: Some(Shown::new("Mute a kind of notice", Group::Notices, 2)),
    paired: Paired::AppAndPhone(50),
    ..mutate("notice.mute")
};

pub(super) static NOTICE_UNMUTE: Row = Row {
    shown: Some(Shown::new("Unmute a kind of notice", Group::Notices, 4)),
    paired: Paired::AppAndPhone(52),
    ..mutate("notice.unmute")
};

pub(super) static NOTICE_POST: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    ..mutate(prefrontal_base::module_notice::POST)
};

pub(super) static NOTICE_RESOLVE: Row = Row {
    // This operation uses the handler’s own caller admission.
    through: Through::PlainWrites,
    ..mutate(prefrontal_base::module_notice::RESOLVE)
};

pub(super) static NOTICE_WATCH: Row = Row {
    // A watch applies the gates for the read it replaces.
    through: Through::Nothing,
    shown: Some(Shown::new("Watch for new notices", Group::Notices, 5)),
    paired: Paired::AppAndPhone(53),
    delivery: Some(&WATCH),
    stream: true,
    ..query("notice.watch")
};
