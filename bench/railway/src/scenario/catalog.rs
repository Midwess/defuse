use super::Events::{self, *};

const MIB: usize = 1024 * 1024;
const PROFILE_BYTES: [usize; 10] = [
    4 * 1024,
    32 * 1024,
    96 * 1024,
    256 * 1024,
    512 * 1024,
    MIB,
    2 * MIB,
    3 * MIB,
    5 * MIB,
    8 * MIB,
];
#[derive(Clone, Copy)]
enum Workflow {
    SaveDocument,
    AppendJournal,
    ReplaceExport,
    SwitchSourceBranch,
    DiscardEditorChanges,
    MergeDataset,
    ResumeBackup,
    CompactSparseIndex,
    EditLockedNotes,
    ArchiveProject,
}

const WORKFLOWS: [Workflow; 10] = [
    Workflow::SaveDocument,
    Workflow::AppendJournal,
    Workflow::ReplaceExport,
    Workflow::SwitchSourceBranch,
    Workflow::DiscardEditorChanges,
    Workflow::MergeDataset,
    Workflow::ResumeBackup,
    Workflow::CompactSparseIndex,
    Workflow::EditLockedNotes,
    Workflow::ArchiveProject,
];

pub(super) const COUNT: usize = WORKFLOWS.len() * PROFILE_BYTES.len();

pub(super) fn name(index: usize) -> &'static str {
    match workflow(index) {
        Workflow::SaveDocument => "save-document",
        Workflow::AppendJournal => "append-journal",
        Workflow::ReplaceExport => "replace-export",
        Workflow::SwitchSourceBranch => "switch-source-branch",
        Workflow::DiscardEditorChanges => "discard-editor-changes",
        Workflow::MergeDataset => "merge-dataset",
        Workflow::ResumeBackup => "resume-backup",
        Workflow::CompactSparseIndex => "compact-sparse-index",
        Workflow::EditLockedNotes => "edit-locked-notes",
        Workflow::ArchiveProject => "archive-project",
    }
}

pub(super) fn plan(index: usize) -> Vec<Events> {
    let profile = index % PROFILE_BYTES.len();
    let bytes = PROFILE_BYTES[profile];
    let end = bytes as u64;
    let offset = end / 4;
    let patch = (bytes / 8).min(32 * 1024);
    let retained = end / 2;

    let mut events = match workflow(index) {
        Workflow::SaveDocument => vec![
            UserCreateOpen("document"),
            write("document", 0, bytes),
            read("document", offset, patch),
            write("document", offset, patch),
            UserFlush,
            UserPublish,
            UserLookup("document"),
            UserAttributes("document"),
            read("document", offset, patch),
            UserDeleteFile("document"),
        ],
        Workflow::AppendJournal => vec![
            UserCreateDirectory("journal"),
            UserCreateFile("journal/current"),
            write("journal/current", 0, bytes),
            UserPublish,
            write("journal/current", end, bytes),
            read("journal/current", end - patch as u64, patch * 2),
            UserSync("journal/current"),
            UserPublish,
            UserStat("journal/current"),
            UserDeleteFile("journal/current"),
            UserDeleteDirectory("journal"),
        ],
        Workflow::ReplaceExport => vec![
            UserCreateDirectory("exports"),
            UserCreateFile("exports/staged"),
            write("exports/staged", 0, bytes),
            UserRename {
                from: "exports/staged",
                to: "exports/published",
            },
            UserPublish,
            UserCreateFile("exports/staged"),
            write("exports/staged", 0, bytes),
            UserRename {
                from: "exports/staged",
                to: "exports/published",
            },
            UserPublish,
            UserList("exports"),
            read("exports/published", offset, patch),
            UserDeleteFile("exports/published"),
            UserDeleteDirectory("exports"),
        ],
        Workflow::SwitchSourceBranch => vec![
            UserCreateDirectory("src"),
            UserCreateFile("src/main"),
            write("src/main", 0, bytes),
            UserPublish,
            UserRename {
                from: "src",
                to: "working",
            },
            write("working/main", offset, patch),
            UserCreateFile("working/module"),
            write("working/module", 0, patch),
            UserPublish,
            UserList("working"),
            read("working/main", offset, patch),
            read("working/module", 0, patch),
            UserDeleteFile("working/main"),
            UserDeleteFile("working/module"),
            UserDeleteDirectory("working"),
        ],
        Workflow::DiscardEditorChanges => vec![
            UserCreateFile("notes"),
            write("notes", 0, bytes),
            UserPublish,
            write("notes", offset, patch),
            UserResize {
                path: "notes",
                size: retained,
            },
            UserAbort,
            UserLookup("notes"),
            read("notes", end - patch as u64, patch),
            UserDeleteFile("notes"),
        ],
        Workflow::MergeDataset => vec![
            UserCreateDirectory("data"),
            UserCreateFile("data/input"),
            write("data/input", 0, bytes),
            UserCreateFile("data/result"),
            write("data/result", 0, bytes),
            UserFlush,
            UserPublish,
            UserLink {
                from: "data/result",
                to: "data/alias",
            },
            UserPublish,
            read("data/input", offset, patch),
            read("data/alias", offset, patch),
            UserLookup("data/result"),
            UserDeleteFile("data/input"),
            UserDeleteFile("data/result"),
            UserDeleteFile("data/alias"),
            UserDeleteDirectory("data"),
        ],
        Workflow::ResumeBackup => vec![
            UserCreateDirectory("backup"),
            UserCreateFile("backup/part"),
            write("backup/part", 0, bytes),
            UserFlush,
            UserReconnect,
            read("backup/part", offset, patch),
            write("backup/part", end, patch),
            UserPublish,
            UserHeartbeat,
            read("backup/part", end, patch),
            UserDeleteFile("backup/part"),
            UserDeleteDirectory("backup"),
        ],
        Workflow::CompactSparseIndex => vec![
            UserCreateFile("index"),
            UserAllocate {
                path: "index",
                offset: 0,
                bytes,
            },
            write("index", end, bytes),
            UserDevice("index"),
            UserZero {
                path: "index",
                offset: end,
                bytes: patch,
            },
            UserPunch {
                path: "index",
                offset: end + offset,
                bytes: patch,
            },
            UserPublish,
            read("index", end, patch),
            read("index", end + offset, patch),
            UserResize {
                path: "index",
                size: end,
            },
            UserPublish,
            UserDeleteFile("index"),
        ],
        Workflow::EditLockedNotes => vec![
            UserCreateFile("shared-notes"),
            write("shared-notes", 0, bytes),
            UserPublish,
            UserLock("shared-notes"),
            read("shared-notes", offset, patch),
            UserUnlock("shared-notes"),
            write("shared-notes", offset, patch),
            UserSync("shared-notes"),
            UserPublish,
            UserStat("shared-notes"),
            UserDeleteFile("shared-notes"),
        ],
        Workflow::ArchiveProject => vec![
            UserCreateDirectory("project"),
            UserCreateFile("project/content"),
            write("project/content", 0, bytes),
            UserSymlink {
                path: "project/latest",
                target: "content",
            },
            UserPublish,
            UserReadLink("project/latest"),
            UserRename {
                from: "project",
                to: "archive",
            },
            UserPublish,
            UserList("archive"),
            UserReadLink("archive/latest"),
            read("archive/content", offset, patch),
            UserDeleteFile("archive/latest"),
            UserDeleteFile("archive/content"),
            UserDeleteDirectory("archive"),
        ],
    };
    events.push(UserPublish);
    events.push(UserList(""));
    events
}

fn workflow(index: usize) -> Workflow {
    WORKFLOWS[index / PROFILE_BYTES.len()]
}

fn write(path: &'static str, offset: u64, bytes: usize) -> Events {
    UserWrite {
        path,
        offset,
        bytes,
    }
}

fn read(path: &'static str, offset: u64, bytes: usize) -> Events {
    UserRead {
        path,
        offset,
        bytes,
    }
}
