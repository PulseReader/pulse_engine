use std::{path::PathBuf, sync::Arc};

use pulse_core::{
    Answer, Bucket, Change, Counts, FileId, FileSet, Filter, Line, LineId, Load, Location,
    Overview, Problem, ProjectId, Question, Row, Sample, Server, SessionId, SourceId, Status,
    Workspace,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Goto {
    Row(usize),
    Latest,
    Line(LineId),
}

#[derive(Debug)]
pub enum Command {
    Open {
        request: u64,
        project: ProjectId,
        sources: Option<Vec<SourceId>>,
        stream: bool,
    },
    Close(SessionId),
    Fetch {
        session: SessionId,
        request: u64,
        filter: Filter,
        from: Option<LineId>,
        before: usize,
        after: usize,
    },
    Show {
        session: SessionId,
        view: u64,
        filter: Filter,
    },
    LoadEarlier(SessionId),
    Copy {
        session: SessionId,
        spans: Vec<(LineId, LineId)>,
        left_out: Vec<LineId>,
    },
    Scroll {
        session: SessionId,
        view: u64,
        to: Goto,
    },
    FindHit {
        session: SessionId,
        view: u64,
        from: Option<LineId>,
        forward: bool,
    },
    Skip {
        session: SessionId,
        file: FileId,
    },
    Change(Change),
    Undo,
    TryLine {
        request: u64,
        project: ProjectId,
        format: String,
        line: String,
    },
    AddFiles {
        project: ProjectId,
        paths: Vec<PathBuf>,
        load: Load,
    },
    ListServers,
    Connect(Server),
    ConnectBucket(Bucket),
    Browse {
        location: Location,
        folder: String,
    },
    AddRemote {
        project: ProjectId,
        location: Location,
        sets: Vec<FileSet>,
        load: Load,
    },
    AddFolder {
        project: ProjectId,
        location: Location,
        folder: String,
        load: Load,
    },
    Follow {
        session: SessionId,
        source: SourceId,
        on: bool,
    },
    TryNow {
        session: SessionId,
        source: SourceId,
    },
    Disconnect {
        session: SessionId,
        source: SourceId,
    },
    Answer {
        question: u64,
        answer: Answer,
    },
}

#[derive(Debug)]
pub enum Update {
    Workspace(Arc<Workspace>),
    Opened {
        request: u64,
        session: SessionId,
    },
    Ready(SessionId),
    ConnectFailed {
        session: SessionId,
        source: SourceId,
        problem: Problem,
    },
    Page {
        session: SessionId,
        request: u64,
        lines: Vec<Arc<Line>>,
        total: usize,
        next: Option<LineId>,
        counts: Counts,
    },
    Rows {
        session: SessionId,
        view: u64,
        trimmed: usize,
        from: usize,
        rows: Vec<Row>,
        start: usize,
        length: usize,
        before: usize,
        total: usize,
        counts: Counts,
    },
    LoadingEarlier {
        session: SessionId,
        loading: bool,
    },
    Earlier {
        session: SessionId,
        view: u64,
        trimmed: usize,
        rows: Vec<Row>,
        start: usize,
        length: usize,
        before: usize,
        total: usize,
        counts: Counts,
    },
    Copied {
        session: SessionId,
        text: String,
        lines: usize,
        total: usize,
    },
    Hit {
        session: SessionId,
        view: u64,
        line: LineId,
    },
    Overview {
        session: SessionId,
        overview: Arc<Overview>,
    },
    Status {
        session: SessionId,
        source: SourceId,
        status: Status,
    },
    Sample {
        request: u64,
        sample: Sample,
    },
    Servers(Vec<Server>),
    Connected(String),
    BucketConnected(String),
    Folder {
        location: Location,
        folder: String,
        folders: Vec<String>,
        sets: Vec<FileSet>,
    },
    Question {
        id: u64,
        question: Question,
    },
    Withdrawn(u64),
    Problem {
        session: Option<SessionId>,
        problem: Problem,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Parts;

    #[test]
    fn everything_can_move_between_threads() {
        fn movable<T: Send + 'static>() {}
        movable::<Command>();
        movable::<Update>();
        movable::<Parts>();
    }
}
